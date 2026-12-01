%%%------------------------------------------------------------------------
%% Copyright 2022, OpenTelemetry Authors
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
%% @doc
%% @end
%%%-------------------------------------------------------------------------
-module(otel_log_handler).

-behaviour(gen_statem).

-include_lib("kernel/include/logger.hrl").
-include_lib("opentelemetry_api/include/opentelemetry.hrl").

-export([start_link/2,
         force_flush/1,
         force_flush/2]).

-export([log/2,
         adding_handler/1,
         removing_handler/1,
         changing_config/3,
         filter_config/1,
         report_cb/1]).

-export([init/1,
         callback_mode/0,
         handle_event/4,
         terminate/3]).

-type config() :: #{id => logger:handler_id(),
                    regname := atom(),
                    queue_counts := atomics:atomics_ref(),
                    config => term(),
                    level => logger:level() | all | none,
                    module => module(),
                    filter_default => log | stop,
                    filters => [{logger:filter_id(), logger:filter()}],
                    formatter => {module(), logger:formatter_config()}}.

-define(DEFAULT_CALL_TIMEOUT, 5000).
-define(DEFAULT_MAX_QUEUE_SIZE, 2048).
-define(DEFAULT_SCHEDULED_DELAY_MS, timer:seconds(5)).

-define(QUEUED, 1).
-define(DROPPED, 2).

-define(name_to_reg_name(Module, Id),
        list_to_atom(lists:concat([Module, "_", Id]))).

-record(data, {exporter             :: {module(), term()} | undefined,
               exporter_config      :: {module(), term()} | undefined,
               resource             :: otel_resource:t(),
               queue_counts         :: atomics:atomics_ref(),
               scheduled_delay_ms   :: integer(),

               config     :: config(),
               batch      :: #{opentelemetry:instrumentation_scope() => [logger:log_event()]},
               batch_size :: non_neg_integer()}).

start_link(RegName, Config) ->
    gen_statem:start_link({local, RegName}, ?MODULE, [RegName, Config], []).

-spec adding_handler(Config) -> {ok, Config} | {error, Reason} when
      Config :: config(),
      Reason :: term().
adding_handler(#{id := Id,
                 module := Module}=Config) ->
    RegName = ?name_to_reg_name(Module, Id),
    Config1 = Config#{regname => RegName,
                      queue_counts => atomics:new(2, [])},
    ChildSpec =
        #{id       => Id,
          start    => {?MODULE, start_link, [RegName, Config1]},
          restart  => temporary,
          shutdown => infinity,
          type     => worker,
          modules  => [?MODULE]},
    case supervisor:start_child(opentelemetry_experimental_sup, ChildSpec) of
        {ok, _Pid} ->
            %% ok = logger_handler_watcher:register_handler(Name,Pid),
            %% OlpOpts = logger_olp:get_opts(Olp),
            {ok, Config1};
        {error, {Reason, Ch}} when is_tuple(Ch), element(1, Ch) == child ->
            {error, Reason};
        {error, _Reason}=Error ->
            Error
    end.

%%%-----------------------------------------------------------------
%%% Export every buffered log now and return once the exporter has returned
-spec force_flush(HandlerId) -> ok | {error, Reason} when
      HandlerId :: logger:handler_id(),
      Reason :: term().
force_flush(HandlerId) ->
    force_flush(HandlerId, ?DEFAULT_CALL_TIMEOUT).

-spec force_flush(HandlerId, Timeout) -> ok | {error, Reason} when
      HandlerId :: logger:handler_id(),
      Timeout :: timeout(),
      Reason :: term().
force_flush(HandlerId, Timeout) ->
    case logger:get_handler_config(HandlerId) of
        {ok, #{module := ?MODULE}} ->
            try
                gen_statem:call(?name_to_reg_name(?MODULE, HandlerId), force_flush, Timeout)
            catch
                exit:Reason ->
                    {error, Reason}
            end;
        {ok, #{module := Module}} ->
            {error, {not_otel_log_handler, Module}};
        {error, _}=Error ->
            Error
    end.

%%%-----------------------------------------------------------------
%%% Updating handler config
-spec changing_config(SetOrUpdate, OldConfig, NewConfig) ->
          {ok,Config} | {error,Reason} when
      SetOrUpdate :: set | update,
      OldConfig :: config(),
      NewConfig :: config(),
      Config :: config(),
      Reason :: term().
changing_config(_SetOrUpdate, #{regname := Id, queue_counts := QueueCounts}, NewConfig) ->
    gen_statem:call(Id, {changing_config, NewConfig#{regname => Id,
                                                     queue_counts => QueueCounts}}).

%%%-----------------------------------------------------------------
%%% Handler being removed
-spec removing_handler(Config) -> ok when
      Config :: config().
removing_handler(#{regname := Id}) ->
    gen_statem:stop(Id).

%%%-----------------------------------------------------------------
%%% Log a string or report
-spec log(LogEvent, Config) -> ok when
      LogEvent :: logger:log_event(),
      Config :: config().
log(#{meta := #{domain := [?MODULE]}}, _Config) ->
    ok;
log(LogEvent=#{meta := Metadata}, Config=#{regname := Id, queue_counts := QueueCounts}) ->
    Scope = case LogEvent of
                #{meta := #{otel_scope := Scope0=#instrumentation_scope{}}} ->
                    Scope0;
                #{meta := #{mfa := {Module, _, _}}} ->
                    opentelemetry:get_application_scope(Module);
                _ ->
                    opentelemetry:instrumentation_scope(<<>>, <<>>, <<>>)
            end,

    case atomics:add_get(QueueCounts, ?QUEUED, 1) > maps:get(max_queue_size, Config, ?DEFAULT_MAX_QUEUE_SIZE) of
        true ->
            atomics:sub(QueueCounts, ?QUEUED, 1),
            atomics:add(QueueCounts, ?DROPPED, 1);
        false ->
            gen_statem:cast(Id, {log, Scope, LogEvent#{meta => observed_time(Metadata)}})
    end.

%% Callers may set `otel_observed_time' themselves, as Unix time in nanoseconds.
observed_time(Metadata=#{otel_observed_time := _}) ->
    Metadata;
observed_time(Metadata) ->
    Metadata#{otel_observed_time => os:system_time(nanosecond)}.

%%%-----------------------------------------------------------------
%%% Remove internal fields from configuration
-spec filter_config(Config) -> Config when
      Config :: config().
filter_config(Config=#{regname := Id}) ->
    gen_statem:call(Id, {filter_config, Config}).

init([_RegName, Config=#{queue_counts := QueueCounts}]) ->
    process_flag(trap_exit, true),

    Resource = otel_resource_detector:get_resource(),

    ScheduledDelay = maps:get(scheduled_delay_ms, Config, ?DEFAULT_SCHEDULED_DELAY_MS),

    ExporterConfig = maps:get(exporter, Config, {opentelemetry_exporter, #{protocol => grpc}}),

    {ok, running, #data{exporter=undefined,
                        exporter_config=ExporterConfig,
                        resource=Resource,
                        queue_counts=QueueCounts,
                        config=Config,
                        scheduled_delay_ms=ScheduledDelay,
                        batch=#{},
                        batch_size=0},
     [{next_event, internal, init_exporter},
      {{timeout, export_logs}, ScheduledDelay, export_logs}]}.

callback_mode() ->
    handle_event_function.

handle_event(internal, init_exporter, _State, Data) ->
    {keep_state, with_exporter(Data)};
handle_event({timeout, export_logs}, export_logs, _State, Data=#data{scheduled_delay_ms=SendInterval}) ->
    {keep_state, export_batch(Data), [{{timeout, export_logs}, SendInterval, export_logs}]};
handle_event({call, From}, {changing_config, NewConfig}, _State, Data) ->
    {keep_state, Data#data{config=NewConfig}, [{reply, From, {ok, NewConfig}}]};
handle_event({call, From}, {filter_config, Config}, _State, Data) ->
    {keep_state, Data, [{reply, From, Config}]};
handle_event({call, From}, force_flush, _State, Data) ->
    {keep_state, export_batch(Data), [{reply, From, ok}]};
handle_event({call, _From}, _Msg, _State, _Data) ->
    keep_state_and_data;
handle_event(cast, {log, Scope, LogEvent}, _State, Data=#data{batch=Logs, batch_size=BatchSize}) ->
    {keep_state, Data#data{batch=maps:update_with(Scope, fun(V) ->
                                                                  [LogEvent | V]
                                                          end, [LogEvent], Logs),
                           batch_size=BatchSize + 1}};
handle_event(_, _, _, _) ->
    keep_state_and_data.

terminate(_Reason, _State, Data) ->
    #data{exporter=Exporter, queue_counts=QueueCounts} = export_batch(Data),
    _ = otel_exporter:shutdown(Exporter),
    atomics:add(QueueCounts, ?DROPPED, atomics:exchange(QueueCounts, ?QUEUED, 0)),
    report_dropped(QueueCounts).

%%

export_batch(Data=#data{batch_size=0, queue_counts=QueueCounts}) ->
    report_dropped(QueueCounts),
    Data;
export_batch(Data0) ->
    Data=#data{exporter=Exporter,
               resource=Resource,
               queue_counts=QueueCounts,
               config=Config,
               batch=Batch,
               batch_size=BatchSize} = with_exporter(Data0),
    case export(Exporter, Resource, Batch, Config) of
        ok ->
            ok;
        failed ->
            atomics:add(QueueCounts, ?DROPPED, BatchSize)
    end,
    atomics:sub(QueueCounts, ?QUEUED, BatchSize),
    report_dropped(QueueCounts),
    Data#data{batch=#{}, batch_size=0}.

with_exporter(Data=#data{exporter=undefined, exporter_config=ExporterConfig}) ->
    Data#data{exporter=otel_exporter:init(ExporterConfig)};
with_exporter(Data) ->
    Data.

report_dropped(QueueCounts) ->
    case atomics:exchange(QueueCounts, ?DROPPED, 0) of
        0 ->
            ok;
        Dropped ->
            ?LOG_WARNING("OpenTelemetry log handler dropped ~b log records", [Dropped],
                         #{domain => [?MODULE]})
    end.

export(undefined, _, _, _) ->
    failed;
export(Exporter, Resource, Batch, Config) ->
    try otel_exporter_logs:export(Exporter, {Batch, Config}, Resource) of
        Result when Result =:= ok; Result =:= success ->
            ok;
        _ ->
            failed
    catch
        Kind:Reason:StackTrace ->
            ?LOG_WARNING(#{source => exporter,
                           during => export,
                           kind => Kind,
                           reason => Reason,
                           exporter => Exporter,
                           stacktrace => StackTrace}, #{report_cb => fun ?MODULE:report_cb/1}),
            failed
    end.

%% logger format functions
report_cb(#{source := exporter,
            during := export,
            kind := Kind,
            reason := Reason,
            exporter := {ExporterModule, _},
            stacktrace := StackTrace}) ->
    {"log exporter threw exception: exporter=~p ~ts",
     [ExporterModule, otel_utils:format_exception(Kind, Reason, StackTrace)]}.
