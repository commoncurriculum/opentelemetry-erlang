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
                    pid := pid(),
                    queue_counts := atomics:atomics_ref(),
                    config => term(),
                    level => logger:level() | all | none,
                    module => module(),
                    filter_default => log | stop,
                    filters => [{logger:filter_id(), logger:filter()}],
                    formatter => {module(), logger:formatter_config()}}.

-define(DEFAULT_CALL_TIMEOUT, 5000).
-define(DEFAULT_MAX_QUEUE_SIZE, 2048).
-define(DEFAULT_MAX_EXPORT_BATCH_SIZE, 512).
-define(DEFAULT_SCHEDULED_DELAY_MS, 1000).

-define(QUEUED, 1).
-define(DROPPED, 2).
-define(LIFECYCLE, 3).

-define(OPEN, 0).
-define(CLOSING, 1).
-define(CLOSED, 2).

-define(name_to_reg_name(Module, Id),
        list_to_atom(lists:concat([Module, "_", Id]))).

-record(data, {exporter             :: {module(), term()} | undefined,
               exporter_config      :: {module(), term()} | undefined,
               resource             :: otel_resource:t(),
               queue_counts         :: atomics:atomics_ref(),
               scheduled_delay_ms   :: pos_integer() | infinity,

               config     :: config(),
               batch      :: #{opentelemetry:instrumentation_scope() => [logger:log_event()]},
               batch_size :: non_neg_integer()}).

start_link(RegName, Config) ->
    gen_statem:start_link({local, RegName}, ?MODULE, [RegName, Config], []).

-spec adding_handler(Config) -> {ok, Config} | {error, Reason} when
      Config :: config(),
      Reason :: term().
adding_handler(Config) ->
    case invalid_settings(Config) of
        [] -> start_handler(Config);
        Invalid -> {error, {invalid_config, Invalid}}
    end.

start_handler(#{id := Id,
                module := Module}=Config) ->
    RegName = ?name_to_reg_name(Module, Id),
    Config1 = Config#{regname => RegName,
                      queue_counts => atomics:new(3, [])},
    %% A removed handler's process may still be exporting when a handler with its id is added.
    ChildSpec =
        #{id       => {Id, make_ref()},
          start    => {?MODULE, start_link, [RegName, Config1]},
          restart  => temporary,
          shutdown => infinity,
          type     => worker,
          modules  => [?MODULE]},
    case supervisor:start_child(opentelemetry_experimental_sup, ChildSpec) of
        {ok, Pid} ->
            watch(Id, Pid, maps:get(queue_counts, Config1)),
            {ok, Config1#{pid => Pid}};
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
changing_config(_SetOrUpdate, OldConfig=#{regname := RegName, pid := Pid, queue_counts := QueueCounts}, NewConfig) ->
    case {invalid_settings(NewConfig),
          maps:get(exporter, NewConfig, undefined) =:= maps:get(exporter, OldConfig, undefined)} of
        {[_ | _]=Invalid, _} ->
            {error, {invalid_config, Invalid}};
        {[], true} ->
            Config = NewConfig#{regname => RegName,
                                pid => Pid,
                                queue_counts => QueueCounts},
            gen_statem:cast(Pid, {changing_config, Config}),
            {ok, Config};
        {[], false} ->
            {error, {cannot_change, exporter}}
    end.

%% These are only used once the process is running, where a bad value crashes it after logger has
%% already accepted the config.
invalid_settings(Config) ->
    [Setting || Setting={Key, Value} <- maps:to_list(maps:with([scheduled_delay_ms,
                                                                 max_queue_size,
                                                                 max_export_batch_size], Config)),
                not valid_setting(Key, Value)].

valid_setting(Key, infinity) when Key =:= scheduled_delay_ms ; Key =:= max_queue_size ->
    true;
valid_setting(_Key, Value) ->
    is_integer(Value) andalso Value > 0.

%%%-----------------------------------------------------------------
%%% Handler being removed
-spec removing_handler(Config) -> ok when
      Config :: config().
%% logger_server waits for this to return before any other handler config call, so the process
%% exports what it has after it returns: `close' queues behind every record already cast. Records
%% go to the pid, so a caller still holding this config never reaches a handler added after it;
%% the name, used only by force_flush, is freed for that handler.
removing_handler(#{regname := RegName, pid := Pid, queue_counts := QueueCounts}) ->
    _ = atomics:compare_exchange(QueueCounts, ?LIFECYCLE, ?OPEN, ?CLOSING),
    gen_statem:cast(Pid, close),
    case whereis(RegName) of
        Pid -> try unregister(RegName) catch error:badarg -> ok end;
        _ -> ok
    end,
    ok.

%%%-----------------------------------------------------------------
%%% Log a string or report
-spec log(LogEvent, Config) -> ok when
      LogEvent :: logger:log_event(),
      Config :: config().
log(#{meta := #{?MODULE := true}}, _Config) ->
    ok;
log(LogEvent=#{meta := Metadata}, Config=#{pid := Pid, queue_counts := QueueCounts}) ->
    case atomics:get(QueueCounts, ?LIFECYCLE) of
        ?OPEN ->
            case reserve_queue_slot(QueueCounts, maps:get(max_queue_size, Config, ?DEFAULT_MAX_QUEUE_SIZE)) of
                full ->
                    count_dropped(QueueCounts, 1);
                reserved ->
                    gen_statem:cast(Pid, {log, scope(LogEvent), LogEvent#{meta => observed_time(Metadata)}}),
                    case atomics:get(QueueCounts, ?LIFECYCLE) of
                        ?CLOSED ->
                            count_dropped(QueueCounts, atomics:exchange(QueueCounts, ?QUEUED, 0));
                        _ ->
                            ok
                    end
            end;
        _ ->
            count_dropped(QueueCounts, 1)
    end.

reserve_queue_slot(QueueCounts, MaxQueueSize) ->
    case atomics:get(QueueCounts, ?QUEUED) of
        Queued when Queued >= MaxQueueSize ->
            full;
        Queued ->
            case atomics:compare_exchange(QueueCounts, ?QUEUED, Queued, Queued + 1) of
                ok -> reserved;
                _ -> reserve_queue_slot(QueueCounts, MaxQueueSize)
            end
    end.

scope(#{meta := #{otel_scope := Scope=#instrumentation_scope{}}}) ->
    Scope;
scope(#{meta := #{mfa := {Module, _, _}}}) ->
    opentelemetry:get_application_scope(Module);
scope(_) ->
    opentelemetry:instrumentation_scope(<<>>, <<>>, <<>>).

%% Callers may set `otel_observed_time' themselves, as Unix time in nanoseconds.
observed_time(Metadata=#{otel_observed_time := _}) ->
    Metadata;
observed_time(Metadata) ->
    Metadata#{otel_observed_time => os:system_time(nanosecond)}.

%%%-----------------------------------------------------------------
%%% Remove internal fields from configuration
-spec filter_config(Config) -> Config when
      Config :: config().
filter_config(Config) ->
    maps:without([regname, pid, queue_counts], Config).

init([_RegName, Config=#{queue_counts := QueueCounts}]) ->
    process_flag(trap_exit, true),
    logger:update_process_metadata(#{?MODULE => true}),

    Resource = otel_resource_detector:get_resource(),

    ScheduledDelay = maps:get(scheduled_delay_ms, Config, ?DEFAULT_SCHEDULED_DELAY_MS),

    ExporterConfig = maps:get(exporter, Config, {otel_exporter_logs_otlp, #{}}),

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
handle_event(cast, {changing_config, NewConfig}, _State, Data=#data{scheduled_delay_ms=ScheduledDelay}) ->
    case maps:get(scheduled_delay_ms, NewConfig, ?DEFAULT_SCHEDULED_DELAY_MS) of
        ScheduledDelay ->
            {keep_state, Data#data{config=NewConfig}};
        NewScheduledDelay ->
            {keep_state, Data#data{config=NewConfig, scheduled_delay_ms=NewScheduledDelay},
             [{{timeout, export_logs}, NewScheduledDelay, export_logs}]}
    end;
handle_event({call, From}, force_flush, _State, Data) ->
    {keep_state, export_batch(Data), [{reply, From, ok}]};
handle_event({call, _From}, _Msg, _State, _Data) ->
    keep_state_and_data;
handle_event(cast, {log, Scope, LogEvent}, _State, Data) ->
    {keep_state, add_log(Scope, LogEvent, Data)};
handle_event(cast, close, _State, Data) ->
    {stop, normal, Data};
handle_event(_, _, _, _) ->
    keep_state_and_data.

%% Once closing, logger sends no more, so the records already in the mailbox are exported.
terminate(_Reason, _State, Data=#data{queue_counts=QueueCounts, config=#{id := HandlerId}}) ->
    stop_receiving(HandlerId, QueueCounts),
    #data{exporter=Exporter} = export_batch(drain(Data)),
    close(QueueCounts),
    try
        otel_exporter:shutdown(Exporter)
    catch
        _:_ ->
            ok
    end.

%% A process killed outright never runs `terminate/3`, so a watcher does its part: the handler is
%% removed and every record queued for the dead process is reported as dropped.
watch(HandlerId, Pid, QueueCounts) ->
    _ = spawn(fun() ->
                      Ref = monitor(process, Pid),
                      receive
                          {'DOWN', Ref, process, Pid, _} ->
                              case atomics:get(QueueCounts, ?LIFECYCLE) of
                                  ?CLOSED ->
                                      ok;
                                  _ ->
                                      stop_receiving(HandlerId, QueueCounts),
                                      close(QueueCounts)
                              end
                      end
              end),
    ok.

%% Stopped by anything but `removing_handler', the handler is removed so logger stops sending it
%% records nobody will export.
stop_receiving(HandlerId, QueueCounts) ->
    case atomics:compare_exchange(QueueCounts, ?LIFECYCLE, ?OPEN, ?CLOSING) of
        ok ->
            _ = spawn(fun() -> logger:remove_handler(HandlerId) end),
            ok;
        _ ->
            ok
    end.

%% Any record cast after this is counted as dropped by its caller.
close(QueueCounts) ->
    atomics:put(QueueCounts, ?LIFECYCLE, ?CLOSED),
    count_dropped(QueueCounts, atomics:exchange(QueueCounts, ?QUEUED, 0)).

%%

drain(Data) ->
    receive
        {'$gen_cast', {log, Scope, LogEvent}} ->
            drain(add_log(Scope, LogEvent, Data))
    after 0 ->
            Data
    end.

add_log(Scope, LogEvent, Data=#data{batch=Logs, batch_size=BatchSize, config=Config}) ->
    Data1 = Data#data{batch=maps:update_with(Scope, fun(V) -> [LogEvent | V] end, [LogEvent], Logs),
                      batch_size=BatchSize + 1},
    case Data1#data.batch_size >= maps:get(max_export_batch_size, Config, ?DEFAULT_MAX_EXPORT_BATCH_SIZE) of
        true ->
            export_batch(Data1);
        false ->
            Data1
    end.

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

%% Once the handler is closed nobody else will read the count, so the caller
%% that adds to it reports it.
count_dropped(QueueCounts, Dropped) ->
    atomics:add(QueueCounts, ?DROPPED, Dropped),
    case atomics:get(QueueCounts, ?LIFECYCLE) of
        ?CLOSED ->
            report_dropped(QueueCounts);
        _ ->
            ok
    end.

report_dropped(QueueCounts) ->
    case atomics:exchange(QueueCounts, ?DROPPED, 0) of
        0 ->
            ok;
        Dropped ->
            ?LOG_WARNING("OpenTelemetry log handler dropped ~b log records", [Dropped],
                         #{?MODULE => true})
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
