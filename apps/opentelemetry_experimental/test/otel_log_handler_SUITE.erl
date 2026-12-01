-module(otel_log_handler_SUITE).

-compile(export_all).

%% Logger permits handler-specific config keys not represented in its closed type.
-eqwalizer({nowarn_function, exports_logs_after_idle_interval/1}).
-eqwalizer({nowarn_function, force_flush_exports_buffered_logs/1}).
-eqwalizer({nowarn_function, force_flush_with_empty_batch/1}).
-eqwalizer({nowarn_function, logged_and_observed_time/1}).
-eqwalizer({nowarn_function, caller_observed_time_is_kept/1}).
-eqwalizer({nowarn_function, failed_exports_are_dropped_and_reported/1}).
-eqwalizer({nowarn_function, full_queue_drops_and_reports/1}).
-eqwalizer({nowarn_function, queue_limit_holds_while_an_export_is_blocked/1}).
-eqwalizer({nowarn_function, removing_the_handler_exports_the_batch/1}).
-eqwalizer({nowarn_function, a_removed_handler_can_be_added_again/1}).
-eqwalizer({nowarn_function, removing_the_handler_shuts_the_exporter_down/1}).
-eqwalizer({nowarn_function, logs_without_an_exporter_are_reported_once/1}).
-eqwalizer({nowarn_function, logs_left_unsent_at_removal_are_reported/1}).
-eqwalizer({nowarn_function, logs_sent_during_removal_are_reported/1}).
-eqwalizer({nowarn_function, supervisor_shutdown_waits_for_the_final_export/1}).
-eqwalizer({nowarn_function, handler_config_can_be_updated/1}).
-eqwalizer({nowarn_function, init_per_suite/1}).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    [exports_logs_after_idle_interval,
     force_flush_exports_buffered_logs,
     force_flush_with_empty_batch,
     force_flush_unknown_handler,
     logged_and_observed_time,
     caller_observed_time_is_kept,
     failed_exports_are_dropped_and_reported,
     full_queue_drops_and_reports,
     queue_limit_holds_while_an_export_is_blocked,
     removing_the_handler_exports_the_batch,
     a_removed_handler_can_be_added_again,
     removing_the_handler_shuts_the_exporter_down,
     logs_without_an_exporter_are_reported_once,
     logs_left_unsent_at_removal_are_reported,
     logs_sent_during_removal_are_reported,
     supervisor_shutdown_waits_for_the_final_export,
     handler_config_can_be_updated].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(opentelemetry_experimental),
    OldPrimary = logger:get_primary_config(),
    ok = logger:update_primary_config(#{level => info}),
    ok = logger:add_handler(drop_reports, ?MODULE, #{level => warning,
                                                     config => #{test_pid => self()}}),
    [{old_primary, OldPrimary} | Config].

init_per_testcase(_TestCase, Config) ->
    ok = logger:update_handler_config(drop_reports, config, #{test_pid => self()}),
    Config.

end_per_testcase(_TestCase, _Config) ->
    flush_drop_reports().

end_per_suite(Config) ->
    ok = logger:remove_handler(drop_reports),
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

%% A failed export is dropped, not retried, and the drop is reported to the
%% other handlers but not exported by this one.
failed_exports_are_dropped_and_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 100}),
    try
        logger:log(warning, <<"first">>),
        ?assertEqual([<<"first">>], export_replying(failed_retryable)),
        ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report()),
        logger:log(warning, <<"second">>),
        ?assertEqual([<<"second">>], export_replying(failed_not_retryable)),
        ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report()),
        logger:log(warning, <<"third">>),
        ?assertEqual([<<"third">>], export_replying(ok))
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
        ?assertEqual(<<"OpenTelemetry log handler dropped 2 log records">>, drop_report())
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% Logs sent while an export is running count against max_queue_size before
%% they reach the handler's mailbox.
queue_limit_holds_while_an_export_is_blocked(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              max_queue_size => 2,
                              scheduled_delay_ms => 100}),
    try
        logger:log(warning, <<"1">>),
        receive
            {export, Exporter, {Batch, _}} ->
                [[#{msg := {string, <<"1">>}}]] = maps:values(Batch),
                [logger:log(warning, Body) || Body <- [<<"2">>, <<"3">>, <<"4">>, <<"5">>]],
                {message_queue_len, 1} =
                    process_info(whereis(otel_log_handler_queue_limit_holds_while_an_export_is_blocked),
                                 message_queue_len),
                Exporter ! {export_result, ok}
        after
            5000 -> ct:fail(no_export)
        end,
        ?assertEqual(<<"OpenTelemetry log handler dropped 3 log records">>, drop_report()),
        ?assertEqual([<<"2">>], export_replying(ok))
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

%% The drop report is not itself queued, so it is not reported as a drop.
logs_without_an_exporter_are_reported_once(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => none,
                              scheduled_delay_ms => 50}),
    try
        logger:log(warning, <<"no exporter">>),
        ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report()),
        receive
            {drop_report, Msg} -> ct:fail({reported_again, Msg})
        after
            500 -> ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

logs_left_unsent_at_removal_are_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 60000}),
    logger:log(warning, <<"never sent">>),
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    ?assertEqual([<<"never sent">>], export_replying(failed_retryable)),
    ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report()),
    unlink(Remover).

logs_sent_during_removal_are_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 60000}),
    logger:log(warning, <<"buffered">>),
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    receive
        {export, Exporter, _} ->
            logger:log(warning, <<"sent during removal">>),
            Exporter ! {export_result, ok}
    after
        5000 -> ct:fail(no_export)
    end,
    ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report()),
    unlink(Remover).

supervisor_shutdown_waits_for_the_final_export(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => warning,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 60000}),
    try
        logger:log(warning, <<"buffered">>),
        Test = self(),
        spawn_link(fun() ->
                           Test ! {terminated, supervisor:terminate_child(opentelemetry_experimental_sup, HandlerId)}
                   end),
        receive
            {export, Exporter, _} ->
                timer:sleep(3000),
                Exporter ! {export_result, failed_retryable}
        after
            5000 -> ct:fail(no_export)
        end,
        ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report()),
        receive
            {terminated, Result} -> ?assertEqual(ok, Result)
        after
            5000 -> ct:fail(not_terminated)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

handler_config_can_be_updated(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, otel_log_handler,
                            #{level => info,
                              exporter => {?MODULE, {replies, self()}},
                              scheduled_delay_ms => 100}),
    try
        ok = logger:update_handler_config(HandlerId, max_queue_size, 1),
        ok = logger:set_handler_config(HandlerId, level, warning),
        {ok, #{level := warning, max_queue_size := 1}} = logger:get_handler_config(HandlerId),
        [logger:log(warning, Body) || Body <- [<<"1">>, <<"2">>]],
        ?assertEqual([<<"1">>], export_replying(ok)),
        ?assertEqual(<<"OpenTelemetry log handler dropped 1 log records">>, drop_report())
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% --- logger handler that forwards the log handler's drop reports to the test process ---
log(#{msg := Msg, meta := #{domain := [otel_log_handler]}}, #{config := #{test_pid := Pid}}) ->
    Pid ! {drop_report, body(Msg)};
log(_LogEvent, _Config) ->
    ok.

drop_report() ->
    receive
        {drop_report, Msg} -> Msg
    after
        5000 -> ct:fail(no_drop_report)
    end.

flush_drop_reports() ->
    receive
        {drop_report, _} -> flush_drop_reports()
    after
        0 -> ok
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
    {ok, {shutdowns, Pid}}.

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
