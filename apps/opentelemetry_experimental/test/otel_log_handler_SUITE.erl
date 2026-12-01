-module(otel_log_handler_SUITE).

-compile(export_all).

%% Logger permits handler-specific config keys not represented in its closed type.
-eqwalizer({nowarn_function, exports_logs_after_idle_interval/1}).
-eqwalizer({nowarn_function, force_flush_exports_buffered_logs/1}).
-eqwalizer({nowarn_function, force_flush_with_empty_batch/1}).
-eqwalizer({nowarn_function, logged_and_observed_time/1}).
-eqwalizer({nowarn_function, caller_observed_time_is_kept/1}).
-eqwalizer({nowarn_function, failed_exports_keep_or_drop_the_batch/1}).
-eqwalizer({nowarn_function, full_queue_drops_and_reports/1}).
-eqwalizer({nowarn_function, removing_the_handler_exports_the_batch/1}).
-eqwalizer({nowarn_function, a_removed_handler_can_be_added_again/1}).
-eqwalizer({nowarn_function, removing_the_handler_shuts_the_exporter_down/1}).
-eqwalizer({nowarn_function, logs_wait_for_the_exporter_to_start/1}).
-eqwalizer({nowarn_function, logs_left_unsent_at_removal_are_reported/1}).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    [exports_logs_after_idle_interval,
     force_flush_exports_buffered_logs,
     force_flush_with_empty_batch,
     force_flush_unknown_handler,
     logged_and_observed_time,
     caller_observed_time_is_kept,
     failed_exports_keep_or_drop_the_batch,
     full_queue_drops_and_reports,
     removing_the_handler_exports_the_batch,
     a_removed_handler_can_be_added_again,
     removing_the_handler_shuts_the_exporter_down,
     logs_wait_for_the_exporter_to_start,
     logs_left_unsent_at_removal_are_reported].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(opentelemetry_experimental),
    OldPrimary = logger:get_primary_config(),
    ok = logger:update_primary_config(#{level => info}),
    [{old_primary, OldPrimary} | Config].

end_per_suite(Config) ->
    ok = logger:set_primary_config(?config(old_primary, Config)),
    _ = application:stop(opentelemetry_experimental),
    ok.

%% An export interval that elapses with no buffered logs must not stop the
%% handler from exporting later logs.
exports_logs_after_idle_interval(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info,
                              exporter => {?MODULE, {logs, self()}},
                              scheduled_delay_ms => 1}),

    %% Let several export intervals elapse with no logs — the condition that
    %% used to wedge the handler.
    timer:sleep(200),
    ok = flush(),

    %% A log emitted after the idle period must still be exported.
    logger:log(info, "post-idle log line", #{}),

    try
        receive
            {logs, _Batch} -> ok
        after
            5000 -> ct:fail(no_export_after_idle_interval)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

force_flush_exports_buffered_logs(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info,
                              exporter => {?MODULE, {logs, self()}},
                              scheduled_delay_ms => timer:hours(1)}),
    try
        logger:log(info, "flushed log line", #{}),
        ok = otel_log_handler:force_flush(HandlerId),
        receive
            {logs, {Batch, _}} ->
                [[#{msg := {string, "flushed log line"}}]] = maps:values(Batch)
        after
            0 -> ct:fail(force_flush_returned_before_export)
        end,
        ok = otel_log_handler:force_flush(HandlerId),
        receive
            {logs, _} -> ct:fail(exported_same_batch_twice)
        after
            0 -> ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

force_flush_with_empty_batch(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info,
                              exporter => {?MODULE, {logs, self()}},
                              scheduled_delay_ms => timer:hours(1)}),
    try
        ok = otel_log_handler:force_flush(HandlerId),
        receive
            {logs, _} -> ct:fail(exported_empty_batch)
        after
            0 -> ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

force_flush_unknown_handler(_Config) ->
    {error, {not_found, no_such_handler}} = otel_log_handler:force_flush(no_such_handler),
    {error, {not_otel_log_handler, logger_std_h}} = otel_log_handler:force_flush(default).

%% The record carries the `time' set by the caller, and an observed time read
%% during the `logger:log' call, not at export.
logged_and_observed_time(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info,
                              exporter => {?MODULE, {logs, self()}},
                              scheduled_delay_ms => 500}),
    LoggedTime = 1700000000123456,
    Msg = <<"observed time log line">>,

    Before = os:system_time(nanosecond),
    logger:log(info, Msg, #{time => LoggedTime}),
    After = os:system_time(nanosecond),

    try
        receive
            {logs, {Batch, HandlerConfig}} ->
                #{resource_logs := [#{scope_logs := ScopeLogs}]} =
                    otel_otlp_logs:to_proto(Batch, otel_resource:create([]), HandlerConfig),
                [#{time_unix_nano := TimeNano,
                   observed_time_unix_nano := ObservedTime,
                   attributes := Attributes}] =
                    [R || #{log_records := Rs} <- ScopeLogs,
                          R=#{body := #{value := {string_value, B}}} <- Rs,
                          B =:= Msg],
                ?assertEqual(LoggedTime * 1000, TimeNano),
                ?assert(Before =< ObservedTime andalso ObservedTime =< After),
                ?assertEqual([], [A || A=#{key := <<"otel_observed_time">>} <- Attributes])
        after
            5000 -> ct:fail(no_export)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% A caller that sets `otel_observed_time' keeps its own value.
caller_observed_time_is_kept(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info,
                              exporter => {?MODULE, {logs, self()}},
                              scheduled_delay_ms => 500}),
    ObservedTime = 1700000000123456789,
    Msg = <<"caller observed time log line">>,
    logger:log(info, Msg, #{otel_observed_time => ObservedTime}),
    try
        receive
            {logs, {Batch, HandlerConfig}} ->
                #{resource_logs := [#{scope_logs := ScopeLogs}]} =
                    otel_otlp_logs:to_proto(Batch, otel_resource:create([]), HandlerConfig),
                [#{observed_time_unix_nano := ObservedTime}] =
                    [R || #{log_records := Rs} <- ScopeLogs,
                          R=#{body := #{value := {string_value, B}}} <- Rs,
                          B =:= Msg]
        after
            5000 -> ct:fail(no_export)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

flush() ->
    receive
        {logs, _} -> flush()
    after
        0 -> ok
    end.

%% A batch whose export fails with a retryable error is exported again with
%% the logs that arrived since; one that fails otherwise is dropped and the
%% drop is logged.
failed_exports_keep_or_drop_the_batch(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 100}),
    try
        logger:log(warning, <<"first">>),
        ?assertEqual([<<"first">>], export_replying(failed_retryable)),
        logger:log(warning, <<"second">>),
        ?assertEqual([<<"first">>, <<"second">>], export_replying(ok)),
        logger:log(warning, <<"third">>),
        ?assertEqual([<<"third">>], export_replying(failed_not_retryable)),
        ?assertEqual([<<"OpenTelemetry log handler dropped 1 log records">>], export_replying(ok))
    after
        _ = logger:remove_handler(HandlerId)
    end.

full_queue_drops_and_reports(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              max_queue_size => 2,
                              scheduled_delay_ms => 500}),
    try
        [logger:log(warning, Body) || Body <- [<<"1">>, <<"2">>, <<"3">>, <<"4">>]],
        ?assertEqual([<<"1">>, <<"2">>], export_replying(ok)),
        ?assertEqual([<<"OpenTelemetry log handler dropped 2 log records">>], export_replying(ok))
    after
        _ = logger:remove_handler(HandlerId)
    end.

removing_the_handler_exports_the_batch(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 60000}),
    logger:log(warning, <<"buffered">>),
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    ?assertEqual([<<"buffered">>], export_replying(ok)),
    unlink(Remover).

a_removed_handler_can_be_added_again(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    HandlerConfig = #{level => info, exporter => {?MODULE, {logs, self()}}},
    ok = logger:add_handler(HandlerId, otel_log_handler, HandlerConfig),
    ok = logger:remove_handler(HandlerId),
    ok = logger:add_handler(HandlerId, otel_log_handler, HandlerConfig),
    ok = logger:remove_handler(HandlerId).

removing_the_handler_shuts_the_exporter_down(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info, exporter => {?MODULE, {shutdowns, self()}}}),
    ok = logger:remove_handler(HandlerId),
    receive
        exporter_shut_down -> ok
    after
        0 -> ct:fail(exporter_not_shut_down)
    end.

logs_wait_for_the_exporter_to_start(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {starts, self()}},
                              scheduled_delay_ms => 100}),
    try
        logger:log(warning, <<"before the exporter started">>),
        ok = start_replying(ignore),
        ok = start_replying(ignore),
        ok = start_replying({ok, {replies, self()}}),
        ?assertEqual([<<"before the exporter started">>], export_replying(ok))
    after
        _ = logger:remove_handler(HandlerId)
    end.

logs_left_unsent_at_removal_are_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 60000}),
    try
        logger:log(warning, <<"never sent">>),
        ok = logger:add_handler(warnings, ?MODULE, #{level => warning, config => #{test_pid => self()}}),
        Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
        ?assertEqual([<<"never sent">>], export_replying(failed_retryable)),
        receive
            {logged, Msg} ->
                ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, body(Msg))
        after
            5000 -> ct:fail(unsent_logs_not_reported)
        end,
        unlink(Remover)
    after
        _ = logger:remove_handler(warnings)
    end.

%% --- logger handler that forwards warnings to the test process ---
log(#{msg := Msg}, #{config := #{test_pid := Pid}}) ->
    Pid ! {logged, Msg}.

start_replying(Result) ->
    receive
        {start, Exporter} ->
            Exporter ! {start_result, Result},
            ok
    after
        5000 -> ct:fail(no_exporter_start)
    end.

export_replying(Result) ->
    receive
        {export, Exporter, {Batch, _HandlerConfig}} ->
            Exporter ! {export_result, Result},
            lists:sort([body(Msg) || Events <- maps:values(Batch),
                                     #{msg := Msg} <- Events])
    after
        5000 -> ct:fail(no_export)
    end.

body({string, Body}) ->
    Body;
body({Format, Args}) ->
    iolist_to_binary(io_lib:format(Format, Args)).

%% --- otel_exporter test double (logs signal) ---
init({logs, Pid}) ->
    {ok, Pid};
init({replies, Pid}) ->
    {ok, {replies, Pid}};
init({shutdowns, Pid}) ->
    {ok, {shutdowns, Pid}};
init({starts, Pid}) ->
    Pid ! {start, self()},
    receive
        {start_result, Result} -> Result
    end.

export(Logs, _Resource, {replies, Pid}) ->
    Pid ! {export, self(), Logs},
    receive
        {export_result, Result} -> Result
    end;
export(Logs, _Resource, Pid) ->
    Pid ! {logs, Logs},
    ok.

shutdown({shutdowns, Pid}) ->
    Pid ! exporter_shut_down,
    ok;
shutdown(_) ->
    ok.
