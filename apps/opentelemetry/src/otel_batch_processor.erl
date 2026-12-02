%%%------------------------------------------------------------------------
%% Copyright 2019, OpenTelemetry Authors
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%% http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%
%% @doc The Batch Span Processor implements the {@link otel_span_processor}
%% behaviour.
%% 
%% It stores finished Spans in a ETS table buffer and exports
%% them on an interval or when the table reaches a maximum size.
%%
%% You can configure these timeouts:
%%
%% <ul>
%% <li>`exporting_timeout_ms': how long to let the exports run before killing.</li>
%% <li>`check_table_size_ms': timeout to check the size of the export table.</li>
%% <li>`scheduled_delay_ms': how often to trigger running the exporters.</li>
%% </ul>
%%
%% The size limit of the table where finished spans are stored can
%% be configured with the `max_queue_size' option.
%% @end
%%%-----------------------------------------------------------------------
-module(otel_batch_processor).

-behaviour(gen_statem).
-behaviour(otel_span_processor).

-export([start_link/1,
         on_start/3,
         on_end/2,
         force_flush/1,
         report_cb/1,

         %% deprecated
         set_exporter/1,
         set_exporter/2,
         set_exporter/3]).

-export([init/1,
         callback_mode/0,
         idle/3,
         exporting/3,
         terminate/3]).

%% uncomment when OTP-23 becomes the minimum required version
%% -deprecated({set_exporter, 1, "set through the otel_tracer_provider instead"}).
%% -deprecated({set_exporter, 2, "set through the otel_tracer_provider instead"}).
%% -deprecated({set_exporter, 3, "set through the otel_tracer_provider instead"}).

-include_lib("opentelemetry_api/include/opentelemetry.hrl").
-include_lib("kernel/include/logger.hrl").
-include("otel_span.hrl").

-record(data, {exporter             :: {module(), term()} | undefined,
               exporter_config      :: {module(), term()} | undefined | none,
               resource             :: otel_resource:t() | undefined,
               runner               :: {pid(), integer() | infinity} | undefined,
               max_queue_size       :: integer() | infinity,
               exporting_timeout_ms :: integer() | infinity,
               check_table_size_ms  :: integer() | infinity,
               scheduled_delay_ms   :: integer(),
               reg_name             :: atom()}).

-define(DEFAULT_MAX_QUEUE_SIZE, 2048).
-define(DEFAULT_SCHEDULED_DELAY_MS, timer:seconds(5)).
-define(DEFAULT_EXPORTER_TIMEOUT_MS, timer:seconds(30)).
-define(DEFAULT_CHECK_TABLE_SIZE_MS, timer:seconds(1)).

-define(GATE_KEY(RegName), {?MODULE, gate, RegName}).

-ifdef(TEST).
-export([table_to_list/1]).
table_to_list(RegName) ->
    ets:tab2list(RegName).
-endif.

%% require a unique name to distinguish multiple batch processors while
%% still having a single name, instead of a possibly changing pid, to
%% communicate with the processor
%% @doc Starts a Batch Span Processor.
%% @end
-spec start_link(#{name := atom() | list(), term() => term()}) -> {ok, pid(), map()}.
start_link(Config=#{name := Name}) ->
    RegisterName = ?REG_NAME(Name),
    Config1 = Config#{reg_name => RegisterName},
    {ok, Pid} = gen_statem:start_link({local, RegisterName}, ?MODULE, [Config1], []),
    {ok, Pid, Config1}.

%% @deprecated Please use {@link otel_tracer_provider}
set_exporter(Exporter) ->
    set_exporter(global, Exporter, []).

%% @deprecated Please use {@link otel_tracer_provider}
-spec set_exporter(module(), term()) -> ok.
set_exporter(Exporter, Options) ->
    gen_statem:call(?REG_NAME(global), {set_exporter, {Exporter, Options}}).

%% @deprecated Please use {@link otel_tracer_provider}
-spec set_exporter(atom(), module(), term()) -> ok.
set_exporter(Name, Exporter, Options) ->
    gen_statem:call(?REG_NAME(Name), {set_exporter, {Exporter, Options}}).

%% @private
-spec on_start(otel_ctx:t(), opentelemetry:span(), otel_span_processor:processor_config())
              -> opentelemetry:span().
on_start(_Ctx, Span, _) ->
    Span.

%% @private
-spec on_end(opentelemetry:span(), otel_span_processor:processor_config())
            -> true | dropped | {error, invalid_span} | {error, no_batch_span_processor} | {error, other}.
on_end(#span{trace_flags=TraceFlags}, _) when not(?IS_SAMPLED(TraceFlags)) ->
    dropped;
on_end(Span=#span{}, #{reg_name := RegName}) ->
    do_insert(RegName, Span);
on_end(_Span, _) ->
    {error, invalid_span}.

%% @private
-spec force_flush(#{reg_name := gen_statem:server_ref()}) -> ok.
force_flush(#{reg_name := RegName}) ->
    gen_statem:cast(RegName, force_flush).

%% @private
init([Args=#{reg_name := RegName}]) ->
    process_flag(trap_exit, true),

    SizeLimit = maps:get(max_queue_size, Args, ?DEFAULT_MAX_QUEUE_SIZE),
    ExportingTimeout = maps:get(exporting_timeout_ms, Args, ?DEFAULT_EXPORTER_TIMEOUT_MS),
    ScheduledDelay = maps:get(scheduled_delay_ms, Args, ?DEFAULT_SCHEDULED_DELAY_MS),
    CheckTableSize = maps:get(check_table_size_ms, Args, ?DEFAULT_CHECK_TABLE_SIZE_MS),

    %% TODO: this should be passed in from the tracer server
    Resource = case maps:find(resource, Args) of
                   {ok, R} ->
                       R;
                   error ->
                       otel_resource_detector:get_resource()
               end,
    %% Resource = otel_tracer_provider:resource(),

    _ = new_export_table(RegName),
    persistent_term:put(?GATE_KEY(RegName), {atomics:new(1, []),
                                             ets:new(otel_batch_processor_writers, [public, {write_concurrency, true}])}),

    %% only enable export table if there is going to be an exporter
    case maps:get(exporter, Args, none) of
        ExporterConfig when ExporterConfig =:= none ; ExporterConfig =:= undefined ->
            disable(RegName);
        ExporterConfig ->
            enable(RegName)
    end,

    {ok, idle, #data{exporter=undefined,
                     exporter_config=ExporterConfig,
                     resource = Resource,
                     max_queue_size=SizeLimit,
                     exporting_timeout_ms=ExportingTimeout,
                     check_table_size_ms=CheckTableSize,
                     scheduled_delay_ms=ScheduledDelay,
                     reg_name=RegName}}.

%% @private
callback_mode() ->
    [state_functions, state_enter].

%% @private
idle(enter, _OldState, Data=#data{exporter=undefined,
                                  exporter_config=ExporterConfig,
                                  scheduled_delay_ms=SendInterval,
                                  check_table_size_ms=CheckInterval,
                                  reg_name=RegName}) ->
    Exporter = init_exporter(RegName, ExporterConfig),
    {keep_state, Data#data{exporter=Exporter},
     [{{timeout, export_spans}, SendInterval, export_spans},
      {{timeout, check_table_size}, CheckInterval, check_table_size}]};
idle(enter, _OldState, #data{scheduled_delay_ms=SendInterval,
                             check_table_size_ms=CheckInterval}) ->
    {keep_state_and_data,
     [{{timeout, export_spans}, SendInterval, export_spans},
      {{timeout, check_table_size}, CheckInterval, check_table_size}]};
idle(_, export_spans, Data=#data{exporter=undefined,
                                 exporter_config=ExporterConfig,
                                 reg_name=RegName}) ->
    Exporter = init_exporter(RegName, ExporterConfig),
    {next_state, exporting, Data#data{exporter=Exporter}};
idle(_, export_spans, Data) ->
    {next_state, exporting, Data};
idle(EventType, Event, Data) ->
    handle_event_(idle, EventType, Event, Data).

%% receiving an `export_spans' timeout while exporting means the `ExportingTimeout'
%% is shorter than the `SendInterval'. Postponing the event will ensure we export
%% after
%% @private
exporting({timeout, export_spans}, export_spans, _) ->
    {keep_state_and_data, [postpone]};
exporting(enter, _OldState, #data{exporter=undefined,
                                  reg_name=RegName}) ->
    %% exporter still undefined, go back to idle
    %% first empty the table and disable the processor so no more spans are added
    %% we wait until the attempt to export to disable so we don't lose spans
    %% on startup but disable once it is clear an exporter isn't being set
    clear_table_and_disable(RegName),

    %% use state timeout to transition to `idle' since we can't set a
    %% new state in an `enter' handler
    {keep_state_and_data, [{state_timeout, 0, no_exporter}]};
exporting(enter, _OldState, Data=#data{exporting_timeout_ms=ExportingTimeout,
                                       scheduled_delay_ms=SendInterval}) ->
    case export_spans(Data) of
        ok ->
            %% in an `enter' handler we can't return a `next_state' or `next_event'
            %% so we rely on a timeout to trigger the transition to `idle'
            {keep_state, Data#data{runner=undefined}, [{state_timeout, 0, empty_table}]};
        {ok, RunnerPid} ->
            {keep_state, Data#data{runner={RunnerPid, deadline(ExportingTimeout)}},
             [{state_timeout, ExportingTimeout, exporting_timeout},
              {{timeout, export_spans}, SendInterval, export_spans}]}
    end;

%% TODO: we need to just check if `exporter=undefined' right?
%% two hacks since we can't transition to a new state or send an action from `enter'
exporting(state_timeout, no_exporter, Data) ->
    {next_state, idle, Data};
exporting(state_timeout, empty_table, Data) ->
    {next_state, idle, Data};

exporting(state_timeout, exporting_timeout, Data) ->
    {next_state, idle, kill_runner(Data)};
%% important to verify the runner and FromPid are the same in case it was sent
%% after kill_runner was called but before it had done the unlink
exporting(info, {'EXIT', FromPid, _}, Data=#data{runner={FromPid, _}}) ->
    complete_exporting(Data);
%% important to verify the runner and FromPid are the same in case it was sent
%% after kill_runner was called but before it had done the unlink
exporting(info, {completed, FromPid}, Data=#data{runner={FromPid, _}}) ->
    complete_exporting(Data);
exporting(EventType, Event, Data) ->
    handle_event_(exporting, EventType, Event, Data).

%% transition to exporting on a force_flush unless we are already exporting
%% if exporting then postpone the event so the force flush happens after
%% this current exporting is complete
handle_event_(exporting, _, force_flush, _Data) ->
    {keep_state_and_data, [postpone]};
handle_event_(_State, _, force_flush, Data) ->
    {next_state, exporting, Data};

handle_event_(_State, {timeout, check_table_size}, check_table_size, #data{max_queue_size=infinity}) ->
    keep_state_and_data;
handle_event_(_State, {timeout, check_table_size}, check_table_size, #data{exporter=undefined,
                                                                           check_table_size_ms=CheckInterval}) ->
    {keep_state_and_data, [{{timeout, check_table_size}, CheckInterval, check_table_size}]};
handle_event_(_State, {timeout, check_table_size}, check_table_size, #data{max_queue_size=MaxQueueSize,
                                                                           check_table_size_ms=CheckInterval,
                                                                           reg_name=RegName}) ->
    case ets:info(RegName, size) of
        M when M >= MaxQueueSize ->
            disable(RegName);
        _ ->
            enable(RegName)
    end,
    {keep_state_and_data, [{{timeout, check_table_size}, CheckInterval, check_table_size}]};
%% the running export still uses the old exporter, and the OTLP gRPC exporter names its
%% channel after this process, so a new one cannot start until the old one is shut down
handle_event_(exporting, {call, _From}, {set_exporter, _ExporterConfig}, _Data) ->
    {keep_state_and_data, [postpone]};
handle_event_(idle, {call, From}, {set_exporter, ExporterConfig}, Data=#data{exporter=OldExporter,
                                                                             reg_name=RegName}) ->
    shutdown_exporter(OldExporter),

    %% enable immediately or else spans will be dropped for a period even after this call returns
    enable(RegName),

    {keep_state, Data#data{exporter=undefined,
                           exporter_config=ExporterConfig},
     [{reply, From, ok}, {next_event, internal, init_exporter}]};
handle_event_(_, internal, init_exporter, Data=#data{exporter=undefined,
                                                     exporter_config=ExporterConfig,
                                                     reg_name=RegName}) ->
    Exporter = init_exporter(RegName, ExporterConfig),
    {keep_state, Data#data{exporter=Exporter}};
handle_event_(_, _, _, _) ->
    keep_state_and_data.

%% @private
terminate(_Reason, _State, Data=#data{exporter=Exporter,
                                      resource=Resource,
                                      reg_name=RegName}) ->
    %% the supervisor kills this process once its shutdown time is up, so waiting for
    %% writers and the runner takes at most half of it; the final export is bounded
    %% only by the exporter's own timeout
    WaitDeadline = erlang:monotonic_time(millisecond) + otel_span_processor_sup:shutdown_ms() div 2,
    disable(RegName),
    await_writers(RegName, WaitDeadline),

    %% `export' is used to perform a blocking export
    _ = export(Exporter, Resource, take_batch(RegName)),
    _ = stop_runner(Data, WaitDeadline),

    %% Synchronously shut the exporter down before this gen_statem exits.
    %% Linked transport resources (e.g. grpcbox channels) clean up via
    %% gproc in their own `terminate'; if we just return here, those
    %% terminations race with the shutdown of the `grpcbox' application
    %% itself and crash with "the table identifier does not refer to an
    %% existing ETS table". See open-telemetry/opentelemetry-erlang#868.
    shutdown_exporter(Exporter).

%%

init_exporter(RegName, ExporterConfig) ->
    case otel_exporter:init(ExporterConfig) of
        Exporter when Exporter =/= undefined andalso Exporter =/= none ->
            enable(RegName),
            Exporter;
        _ ->
            %% exporter is undefined/none
            %% disable the insertion of new spans and empty the table
            clear_table_and_disable(RegName),
            undefined
    end.

clear_table_and_disable(RegName) ->
    disable(RegName),
    ets:delete_all_objects(RegName).

enable(RegName)->
    {Enabled, _Writers} = persistent_term:get(?GATE_KEY(RegName)),
    atomics:put(Enabled, 1, 1).

disable(RegName) ->
    {Enabled, _Writers} = persistent_term:get(?GATE_KEY(RegName)),
    _ = atomics:exchange(Enabled, 1, 0),
    ok.

%% a writer that saw inserts enabled may not have inserted yet; a writer that
%% was killed before it could deregister is dead, so it does not hold this up
await_writers(RegName, Deadline) ->
    {_Enabled, Writers} = persistent_term:get(?GATE_KEY(RegName)),
    case lists:any(fun({Writer}) -> is_process_alive(Writer) end, ets:tab2list(Writers))
        andalso until(Deadline) > 0 of
        true ->
            timer:sleep(1),
            await_writers(RegName, Deadline);
        false ->
            ok
    end.

do_insert(RegName, Span) ->
    try
        {Enabled, Writers} = persistent_term:get(?GATE_KEY(RegName)),
        case register_writer(Writers) of
            true ->
                try
                    %% read-modify-writes order this read after the registration, as
                    %% the exchange in disable/1 orders terminate's read of the writers
                    case atomics:add_get(Enabled, 1, 0) of
                        1 -> ets:insert(RegName, Span);
                        0 -> dropped
                    end
                after
                    deregister_writer(Writers)
                end;
            false ->
                dropped
        end
    catch
        error:badarg ->
            {error, no_batch_span_processor};
        _:_ ->
            {error, other}
    end.

%% the writers table is gone once the processor has stopped
register_writer(Writers) ->
    try
        ets:insert(Writers, {self()})
    catch
        error:badarg -> false
    end.

deregister_writer(Writers) ->
    try
        ets:delete(Writers, self())
    catch
        error:badarg -> true
    end.

complete_exporting(Data) ->
    {next_state, idle, Data#data{runner=undefined}}.

stop_runner(Data=#data{runner=undefined}, _Deadline) ->
    Data;
stop_runner(Data=#data{runner={RunnerPid, RunnerDeadline}}, Deadline) ->
    receive
        {'EXIT', RunnerPid, _} ->
            Data#data{runner=undefined}
    after until(min(RunnerDeadline, Deadline)) ->
            kill_runner(Data)
    end.

kill_runner(Data=#data{runner={RunnerPid, _}}) ->
    Mon = erlang:monitor(process, RunnerPid),
    erlang:unlink(RunnerPid),
    erlang:exit(RunnerPid, kill),
    receive
        {'DOWN', Mon, process, RunnerPid, _} ->
            Data#data{runner=undefined}
    end.

deadline(infinity) ->
    infinity;
deadline(Timeout) ->
    erlang:monotonic_time(millisecond) + Timeout.

until(infinity) ->
    infinity;
until(Deadline) ->
    max(0, Deadline - erlang:monotonic_time(millisecond)).

shutdown_exporter(Exporter) ->
    try
        otel_exporter:shutdown(Exporter)
    catch
        Kind:Reason ->
            ?LOG_WARNING("span exporter failed to shut down: ~tp:~tp", [Kind, Reason])
    end,
    ok.

new_export_table(Name) ->
     ets:new(Name, [public,
                    named_table,
                    {write_concurrency, true},
                    duplicate_bag,
                    %% OpenTelemetry exporter protos group by the
                    %% instrumentation_scope. So using instrumentation_scope
                    %% as the key means we can easily lookup all spans for
                    %% for each instrumentation_scope and export together.
                    {keypos, #span.instrumentation_scope}]).

export_spans(#data{exporter=Exporter,
                   resource=Resource,
                   reg_name=RegName}) ->
    case ets:info(RegName, size) of
        0 ->
            %% nothing to do if the table is empty
            ok;
        _ ->
            %% drained here so a size check cannot see the old size after inserts are enabled
            Batch = take_batch(RegName),
            enable(RegName),

            Self = self(),
            RunnerPid = erlang:spawn_link(fun() -> send_spans(Self, Resource, Exporter) end),
            ets:give_away(Batch, RunnerPid, export),
            {ok, RunnerPid}
    end.

send_spans(FromPid, Resource, Exporter) ->
    receive
        {'ETS-TRANSFER', Batch, FromPid, export} ->
            export(Exporter, Resource, Batch),
            completed(FromPid)
    end.

%% takes each scope present when the drain starts once, so sustained writes
%% cannot keep it going; spans inserted meanwhile wait for the next export
take_batch(Table) ->
    Batch = ets:new(otel_export_batch, [duplicate_bag, {keypos, #span.instrumentation_scope}]),
    ets:safe_fixtable(Table, true),
    InstrumentationScopes = instrumentation_scopes(Table, ets:first(Table), []),
    ets:safe_fixtable(Table, false),
    lists:foreach(fun(InstrumentationScope) ->
                          ets:insert(Batch, ets:take(Table, InstrumentationScope))
                  end, InstrumentationScopes),
    Batch.

instrumentation_scopes(_Table, '$end_of_table', Acc) ->
    Acc;
instrumentation_scopes(Table, InstrumentationScope, Acc) ->
    instrumentation_scopes(Table, ets:next(Table, InstrumentationScope), [InstrumentationScope | Acc]).

completed(FromPid) ->
    FromPid ! {completed, self()}.

export(undefined, _, _) ->
    true;
export(Exporter, Resource, SpansTid) ->
    %% don't let a exporter exception crash us
    %% and return true if exporter failed
    try
        otel_exporter_traces:export(Exporter, SpansTid, Resource) =:= failed_not_retryable
    catch
        Kind:Reason:StackTrace ->
            ?LOG_INFO(#{source => exporter,
                        during => export,
                        kind => Kind,
                        reason => Reason,
                        exporter => Exporter,
                        stacktrace => StackTrace}, #{report_cb => fun ?MODULE:report_cb/1}),
            true
    end.

%% logger format functions
%% @private
report_cb(#{source := exporter,
            during := export,
            kind := Kind,
            reason := Reason,
            exporter := {ExporterModule, _},
            stacktrace := StackTrace}) ->
    {"span exporter threw exception: exporter=~p ~ts",
     [ExporterModule, otel_utils:format_exception(Kind, Reason, StackTrace)]}.
