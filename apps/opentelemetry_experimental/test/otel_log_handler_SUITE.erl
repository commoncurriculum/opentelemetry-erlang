-module(otel_log_handler_SUITE).

-compile(export_all).

%% Logger permits handler-specific config keys not represented in its closed type.
-eqwalizer({nowarn_function, add_handler/2}).
-eqwalizer({nowarn_function, add_handler/3}).
-eqwalizer({nowarn_function, handler_config_can_be_updated/1}).
-eqwalizer({nowarn_function, logger_config_calls_do_not_wait_for_an_export/1}).
-eqwalizer({nowarn_function, init_per_suite/1}).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    [exports_logs_after_idle_interval,
     force_flush_exports_buffered_logs,
     force_flush_with_empty_batch,
     force_flush_unknown_handler,
     force_flush_honours_its_timeout_while_an_export_is_blocked,
     logged_and_observed_time,
     caller_observed_time_is_kept,
     failed_exports_are_dropped_and_reported,
     full_queue_drops_and_reports,
     queue_limit_holds_while_an_export_is_blocked,
     a_full_batch_is_exported_without_waiting,
     removing_the_handler_exports_the_batch,
     a_removed_handler_can_be_added_again,
     removing_the_handler_shuts_the_exporter_down,
     logs_without_an_exporter_are_reported_once,
     logs_left_unsent_at_removal_are_reported,
     an_exporter_shutdown_crash_still_reports_drops,
     every_log_sent_while_the_handler_is_removed_is_accounted_for,
     supervisor_shutdown_waits_for_the_final_export,
     handler_config_can_be_updated,
     logger_config_calls_do_not_wait_for_an_export,
     removing_the_handler_does_not_wait_for_its_exports,
     a_stopping_handler_process_does_not_block_logger_config_calls,
     a_caller_holding_a_removed_handlers_config_never_reaches_its_successor,
     logs_from_the_handler_process_are_not_exported,
     logs_from_another_handlers_process_are_not_exported,
     a_killed_handler_is_removed_and_its_logs_reported,
     other_config_changes_do_not_delay_the_timed_export,
     the_export_interval_can_be_changed,
     the_exporter_cannot_be_changed,
     removing_an_http_handler_stops_its_httpc_profile,
     exporters_in_one_process_keep_their_own_httpc_profiles,
     a_failed_exporter_init_leaves_no_httpc_profile,
     a_grpc_exporter_shutdown_stops_its_channel_and_spares_its_owner,
     the_default_exporter_exports_logs,
     a_new_grpc_exporter_exports_at_once,
     restarted_exporters_reuse_their_httpc_profile_names,
     the_logs_protocol_variable_is_read,
     invalid_settings_are_refused,
     infinite_queue_and_interval_are_accepted].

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
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 1}),

    timer:sleep(200),
    ok = flush(),

    emit(info, "post-idle log line"),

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
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => timer:hours(1)}),
    try
        emit(info, "flushed log line"),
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
    ok = add_handler(HandlerId, #{level => info,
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

force_flush_honours_its_timeout_while_an_export_is_blocked(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 50}),
    try
        emit(warning, <<"blocks the export">>),
        receive
            {export, Exporter, _} ->
                Started = erlang:monotonic_time(millisecond),
                ?assertMatch({error, {timeout, _}}, otel_log_handler:force_flush(HandlerId, 100)),
                ?assert(erlang:monotonic_time(millisecond) - Started < 1000),
                Exporter ! {export_result, ok}
        after
            5000 -> ct:fail(no_export)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% The record carries the `time' set by the caller, and an observed time read
%% during the `logger:log' call, not at export.
logged_and_observed_time(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 500}),
    LoggedTime = 1700000000123456,
    Msg = <<"observed time log line">>,

    Before = os:system_time(nanosecond),
    emit(info, Msg, #{time => LoggedTime}),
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
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 500}),
    ObservedTime = 1700000000123456789,
    Msg = <<"caller observed time log line">>,
    emit(info, Msg, #{otel_observed_time => ObservedTime}),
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

%% A failed export is dropped, not retried, and the drop is reported to the
%% other handlers but not exported by this one.
failed_exports_are_dropped_and_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 100}),
    try
        emit(warning, <<"first">>),
        ?assertEqual([<<"first">>], export_replying(failed_retryable)),
        ?assertEqual(1, drop_report()),
        emit(warning, <<"second">>),
        ?assertEqual([<<"second">>], export_replying(failed_not_retryable)),
        ?assertEqual(1, drop_report()),
        emit(warning, <<"third">>),
        ?assertEqual([<<"third">>], export_replying(ok))
    after
        _ = logger:remove_handler(HandlerId)
    end.

full_queue_drops_and_reports(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  max_queue_size => 2,
                                  scheduled_delay_ms => 500}),
    try
        [emit(warning, Body) || Body <- [<<"1">>, <<"2">>, <<"3">>, <<"4">>]],
        ?assertEqual([<<"1">>, <<"2">>], export_replying(ok)),
        ?assertEqual(2, drop_report())
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% Logs sent while an export is running count against max_queue_size before
%% they reach the handler's mailbox.
queue_limit_holds_while_an_export_is_blocked(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  max_queue_size => 2,
                                  scheduled_delay_ms => 100}),
    try
        emit(warning, <<"1">>),
        receive
            {export, Exporter, {Batch, _}} ->
                [[#{msg := {string, <<"1">>}}]] = maps:values(Batch),
                [emit(warning, Body) || Body <- [<<"2">>, <<"3">>, <<"4">>, <<"5">>]],
                {message_queue_len, 1} =
                    process_info(whereis(otel_log_handler_queue_limit_holds_while_an_export_is_blocked),
                                 message_queue_len),
                Exporter ! {export_result, ok}
        after
            5000 -> ct:fail(no_export)
        end,
        ?assertEqual(3, drop_report()),
        ?assertEqual([<<"2">>], export_replying(ok))
    after
        _ = logger:remove_handler(HandlerId)
    end.

a_full_batch_is_exported_without_waiting(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  max_export_batch_size => 2,
                                  scheduled_delay_ms => timer:hours(1)}),
    [emit(warning, Body) || Body <- [<<"1">>, <<"2">>, <<"3">>]],
    ?assertEqual([<<"1">>, <<"2">>], export_replying(ok)),
    receive
        {export, _, _} -> ct:fail(exported_a_partial_batch)
    after
        200 -> ok
    end,
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    ?assertEqual([<<"3">>], export_replying(ok)),
    unlink(Remover).

removing_the_handler_exports_the_batch(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 60000}),
    emit(warning, <<"buffered">>),
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    ?assertEqual([<<"buffered">>], export_replying(ok)),
    unlink(Remover).

a_removed_handler_can_be_added_again(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    HandlerConfig = #{level => info, exporter => {?MODULE, {logs, self()}}},
    ok = add_handler(HandlerId, HandlerConfig),
    ok = logger:remove_handler(HandlerId),
    ok = add_handler(HandlerId, HandlerConfig),
    ok = logger:remove_handler(HandlerId).

removing_the_handler_shuts_the_exporter_down(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info, exporter => {?MODULE, {shutdowns, self()}}}),
    ok = logger:remove_handler(HandlerId),
    receive
        exporter_shut_down -> ok
    after
        5000 -> ct:fail(exporter_not_shut_down)
    end.

%% The drop report is not itself queued, so it is not reported as a drop.
logs_without_an_exporter_are_reported_once(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => none,
                                  scheduled_delay_ms => 50}),
    try
        emit(warning, <<"no exporter">>),
        ?assertEqual(1, drop_report()),
        receive
            {drop_report, Dropped} -> ct:fail({reported_again, Dropped})
        after
            500 -> ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

logs_left_unsent_at_removal_are_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 60000}),
    emit(warning, <<"never sent">>),
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    ?assertEqual([<<"never sent">>], export_replying(failed_retryable)),
    ?assertEqual(1, drop_report()),
    unlink(Remover).

an_exporter_shutdown_crash_still_reports_drops(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {crashing_shutdown, self()}},
                                  scheduled_delay_ms => 60000}),
    emit(warning, <<"buffered">>),
    Remover = spawn_link(fun() -> ok = logger:remove_handler(HandlerId) end),
    ?assertEqual([<<"buffered">>], export_replying(failed_retryable)),
    ?assertEqual(1, drop_report()),
    unlink(Remover).

%% Every record the handler is given while it is being removed is either
%% exported or reported as dropped.
every_log_sent_while_the_handler_is_removed_is_accounted_for(_Config) ->
    [removal_round(Round) || Round <- lists:seq(1, 20)],
    ok.

removal_round(Round) ->
    HandlerId = list_to_atom("removal_round_" ++ integer_to_list(Round)),
    Seen = atomics:new(1, []),
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {counts, self()}},
                                  scheduled_delay_ms => 5},
                     Seen),
    Loggers = [spawn_monitor(fun() -> log_until_stopped() end) || _ <- lists:seq(1, 8)],
    timer:sleep(20),
    HandlerRef = monitor(process, handler_pid(HandlerId)),
    ok = logger:remove_handler(HandlerId),
    [begin
         Logger ! stop,
         receive {'DOWN', Ref, process, Logger, normal} -> ok end
     end || {Logger, Ref} <- Loggers],
    receive {'DOWN', HandlerRef, process, _, _} -> ok end,
    ?assertEqual(atomics:get(Seen, 1), exported() + drops()).

log_until_stopped() ->
    emit(warning, <<"racing removal">>),
    receive
        stop -> ok
    after
        0 -> log_until_stopped()
    end.

exported() ->
    receive
        {exported, N} -> N + exported()
    after
        0 -> 0
    end.

drops() ->
    receive
        {drop_report, N} -> N + drops()
    after
        100 -> 0
    end.

supervisor_shutdown_waits_for_the_final_export(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 60000}),
    try
        emit(warning, <<"buffered">>),
        Test = self(),
        spawn_link(fun() ->
                           Test ! {terminated, supervisor:terminate_child(opentelemetry_experimental_sup, child_id(HandlerId))}
                   end),
        receive
            {export, Exporter, _} ->
                timer:sleep(3000),
                Exporter ! {export_result, failed_retryable}
        after
            5000 -> ct:fail(no_export)
        end,
        ?assertEqual(1, drop_report()),
        receive
            {terminated, Result} -> ?assertEqual(ok, Result)
        after
            5000 -> ct:fail(not_terminated)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

wait_until_removed(HandlerId, 0) ->
    ct:fail({still_installed, HandlerId});
wait_until_removed(HandlerId, Tries) ->
    case logger:get_handler_config(HandlerId) of
        {error, {not_found, HandlerId}} ->
            ok;
        {ok, _} ->
            timer:sleep(20),
            wait_until_removed(HandlerId, Tries - 1)
    end.

handler_config_can_be_updated(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 100}),
    try
        ok = logger:update_handler_config(HandlerId, max_queue_size, 1),
        ok = logger:set_handler_config(HandlerId, level, warning),
        {ok, #{level := warning, max_queue_size := 1} = Config} = logger:get_handler_config(HandlerId),
        ?assertNot(maps:is_key(regname, Config)),
        ?assertNot(maps:is_key(queue_counts, Config)),
        [emit(warning, Body) || Body <- [<<"1">>, <<"2">>]],
        ?assertEqual([<<"1">>], export_replying(ok)),
        ?assertEqual(1, drop_report())
    after
        _ = logger:remove_handler(HandlerId)
    end.

logger_config_calls_do_not_wait_for_an_export(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 50}),
    try
        emit(warning, <<"blocks the export">>),
        receive
            {export, Exporter, _} ->
                {Micros, ok} = timer:tc(fun() ->
                                                ok = logger:update_handler_config(HandlerId, max_queue_size, 10),
                                                {ok, _} = logger:get_handler_config(HandlerId),
                                                ok
                                        end),
                ?assert(Micros < 1000000),
                Exporter ! {export_result, ok}
        after
            5000 -> ct:fail(no_export)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

removing_the_handler_does_not_wait_for_its_exports(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 60000}),
    emit(warning, <<"exported after removal">>),
    {Micros, ok} = timer:tc(fun() -> logger:remove_handler(HandlerId) end),
    ?assert(Micros < 1000000),
    receive
        {export, Exporter, _} ->
            {ConfigMicros, ok} = timer:tc(fun() -> logger:update_handler_config(drop_reports, level, warning) end),
            ?assert(ConfigMicros < 1000000),
            ok = add_handler(HandlerId, #{level => warning, exporter => {?MODULE, {logs, self()}}}),
            ok = logger:remove_handler(HandlerId),
            Exporter ! {export_result, ok}
    after
        5000 -> ct:fail(no_export)
    end.

a_stopping_handler_process_does_not_block_logger_config_calls(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {replies, self()}},
                                  scheduled_delay_ms => 60000}),
    emit(warning, <<"exported while stopping">>),
    Terminator = spawn_link(fun() -> ok = supervisor:terminate_child(opentelemetry_experimental_sup, child_id(HandlerId)) end),
    receive
        {export, Exporter, _} ->
            ok = wait_until_removed(HandlerId, 50),
            {Micros, ok} = timer:tc(fun() -> logger:update_handler_config(drop_reports, level, warning) end),
            ?assert(Micros < 1000000),
            Exporter ! {export_result, ok}
    after
        5000 -> ct:fail(no_export)
    end,
    unlink(Terminator).

%% A logger caller can read a handler's config just before the handler is removed and log with
%% it after a handler with the same id was added.
a_caller_holding_a_removed_handlers_config_never_reaches_its_successor(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    {ok, Stale} = otel_log_handler:adding_handler(#{id => HandlerId, module => otel_log_handler,
                                                    exporter => {?MODULE, {logs, self()}}}),
    StaleRef = monitor(process, maps:get(pid, Stale)),
    ok = otel_log_handler:removing_handler(Stale),
    receive {'DOWN', StaleRef, process, _, _} -> ok end,
    ok = add_handler(HandlerId, #{level => warning, exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 60000}),
    try
        ok = otel_log_handler:log(#{level => warning, msg => {string, "stale"}, meta => #{time => 0}}, Stale),
        ?assertEqual(1, drop_report()),
        ok = otel_log_handler:force_flush(HandlerId),
        receive
            {logs, Logs} -> ct:fail({successor_exported, Logs})
        after
            0 -> ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

%% The exporter runs in the handler process, and what it logs, such as a failed export, must not
%% be queued again or a single failure keeps the handler exporting forever.
logs_from_the_handler_process_are_not_exported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {logging, self()}},
                                  scheduled_delay_ms => 10}),
    try
        emit(info, <<"app">>),
        receive
            {logs, Logs} -> ?assertEqual([<<"app">>], bodies(Logs))
        after
            5000 -> ct:fail(no_export)
        end,
        receive
            {logs, More} -> ct:fail({exported_its_own_log, bodies(More)})
        after
            500 -> ok
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

logs_from_another_handlers_process_are_not_exported(_Config) ->
    [First, Second] = Handlers = [?FUNCTION_NAME, list_to_atom(atom_to_list(?FUNCTION_NAME) ++ "_2")],
    ok = add_handler(First, #{level => info, exporter => {?MODULE, {logging, self()}}, scheduled_delay_ms => 10}),
    ok = add_handler(Second, #{level => info, exporter => {?MODULE, {logging, self()}}, scheduled_delay_ms => 10}),
    try
        emit(info, <<"app">>),
        [receive
             {logs, Logs} -> ?assertEqual([<<"app">>], bodies(Logs))
         after
             5000 -> ct:fail(no_export)
         end || _ <- Handlers],
        receive
            {logs, More} -> ct:fail({exported_another_handlers_log, bodies(More)})
        after
            500 -> ok
        end
    after
        [_ = logger:remove_handler(H) || H <- Handlers]
    end.

%% A kill skips terminate/3, so the logs the process held are lost and must be reported.
a_killed_handler_is_removed_and_its_logs_reported(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info, exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 60000}),
    [emit(info, Body) || Body <- [<<"1">>, <<"2">>, <<"3">>]],
    exit(handler_pid(HandlerId), kill),
    ?assertEqual(3, drop_report()),
    ok = wait_until_removed(HandlerId, 250).

other_config_changes_do_not_delay_the_timed_export(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info, exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 300}),
    try
        emit(info, <<"timed">>),
        Updater = spawn_link(fun() -> update_level_every_50ms(HandlerId) end),
        receive
            {logs, Logs} -> ?assertEqual([<<"timed">>], bodies(Logs))
        after
            2000 -> ct:fail(timed_export_postponed)
        end,
        unlink(Updater),
        exit(Updater, kill)
    after
        _ = logger:remove_handler(HandlerId)
    end.

update_level_every_50ms(HandlerId) ->
    ok = logger:update_handler_config(HandlerId, level, info),
    timer:sleep(50),
    update_level_every_50ms(HandlerId).

the_export_interval_can_be_changed(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {?MODULE, {logs, self()}},
                                  scheduled_delay_ms => 60000}),
    try
        ok = logger:update_handler_config(HandlerId, scheduled_delay_ms, 10),
        emit(info, <<"soon">>),
        receive
            {logs, Logs} -> ?assertEqual([<<"soon">>], bodies(Logs))
        after
            5000 -> ct:fail(still_on_the_old_interval)
        end
    after
        _ = logger:remove_handler(HandlerId)
    end.

the_exporter_cannot_be_changed(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => info, exporter => {?MODULE, {logs, self()}}}),
    try
        ?assertEqual({error, {cannot_change, exporter}},
                     logger:update_handler_config(HandlerId, exporter, {?MODULE, {counts, self()}})),
        ?assertMatch({ok, #{exporter := {?MODULE, {logs, _}}}}, logger:get_handler_config(HandlerId))
    after
        _ = logger:remove_handler(HandlerId)
    end.

removing_an_http_handler_stops_its_httpc_profile(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    HttpcProfiles = fun() -> [P || {httpc, P} <- inets:services()] end,
    Before = HttpcProfiles(),
    ok = add_handler(HandlerId, #{level => info,
                                  exporter => {otel_exporter_logs_otlp,
                                               #{protocol => http_protobuf,
                                                 endpoints => ["http://localhost:4318"]}}}),
    Pid = handler_pid(HandlerId),
    ok = otel_log_handler:force_flush(HandlerId),
    ?assertEqual(1, length(HttpcProfiles() -- Before)),
    Ref = monitor(process, Pid),
    ok = logger:remove_handler(HandlerId),
    receive {'DOWN', Ref, process, Pid, _} -> ok after 5000 -> ct:fail(handler_still_running) end,
    ?assertEqual([], HttpcProfiles() -- Before).

exporters_in_one_process_keep_their_own_httpc_profiles(_Config) ->
    HttpcProfiles = fun() -> [P || {httpc, P} <- inets:services()] end,
    Opts = #{protocol => http_protobuf, endpoints => ["http://localhost:4318"]},
    Before = HttpcProfiles(),
    {ok, First} = otel_exporter_logs_otlp:init(Opts),
    [FirstProfile] = HttpcProfiles() -- Before,
    {ok, Second} = otel_exporter_logs_otlp:init(Opts),
    [SecondProfile] = HttpcProfiles() -- [FirstProfile | Before],
    ok = otel_exporter_logs_otlp:shutdown(First),
    ?assertEqual([SecondProfile], HttpcProfiles() -- Before),
    ok = otel_exporter_logs_otlp:shutdown(Second),
    ?assertEqual([], HttpcProfiles() -- Before).

a_failed_exporter_init_leaves_no_httpc_profile(_Config) ->
    HttpcProfiles = fun() -> [P || {httpc, P} <- inets:services()] end,
    Before = HttpcProfiles(),
    Exporter = {otel_exporter_logs_otlp, #{protocol => http_protobuf,
                                           endpoints => ["htp://localhost:4318"]}},
    ?assertEqual(undefined, otel_exporter:init(Exporter)),
    ?assertEqual([], HttpcProfiles() -- Before).

a_grpc_exporter_shutdown_stops_its_channel_and_spares_its_owner(_Config) ->
    {links, Before} = process_info(self(), links),
    {ok, Exporter} = otel_exporter_logs_otlp:init(#{protocol => grpc,
                                                    endpoints => ["http://localhost:4317"]}),
    {links, After} = process_info(self(), links),
    [Channel] = After -- Before,
    Ref = monitor(process, Channel),
    ?assertEqual(ok, otel_exporter_logs_otlp:shutdown(Exporter)),
    receive {'DOWN', Ref, process, Channel, _} -> ok after 5000 -> ct:fail(channel_still_running) end.

%% Needs the collector from docker compose on localhost:4317 (gRPC) and 4318 (HTTP).
the_default_exporter_exports_logs(_Config) ->
    exports_without_drops(#{level => warning}),
    os:putenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
    try
        exports_without_drops(#{level => warning})
    after
        os:unsetenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    end.

%% Each round flushes right after the handler starts, when its gRPC channel has only just been created.
a_new_grpc_exporter_exports_at_once(_Config) ->
    exports_without_drops(#{level => warning,
                            exporter => {otel_exporter_logs_otlp, #{protocol => grpc}}}).

exports_without_drops(HandlerConfig) ->
    HandlerId = ?FUNCTION_NAME,
    lists:foreach(
      fun(_) ->
              ok = add_handler(HandlerId, HandlerConfig),
              try
                  emit(warning, <<"to the collector">>),
                  ok = otel_log_handler:force_flush(HandlerId)
              after
                  ok = logger:remove_handler(HandlerId)
              end
      end, lists:seq(1, 20)),
    receive {drop_report, Dropped} -> ct:fail({dropped, Dropped}) after 1000 -> ok end.

restarted_exporters_reuse_their_httpc_profile_names(_Config) ->
    Opts = #{protocol => http_protobuf, endpoints => ["http://localhost:4318"]},
    Restart = fun() ->
                      {ok, Exporter} = otel_exporter_logs_otlp:init(Opts),
                      ok = otel_exporter_logs_otlp:shutdown(Exporter),
                      undefined = otel_exporter:init({otel_exporter_logs_otlp,
                                                      Opts#{httpc_options => [{max_sessions, bad}]}})
              end,
    Restart(),
    Atoms = erlang:system_info(atom_count),
    [Restart() || _ <- lists:seq(1, 50)],
    ?assertEqual(Atoms, erlang:system_info(atom_count)).

the_logs_protocol_variable_is_read(_Config) ->
    os:putenv("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL", "grpc"),
    try
        {ok, Exporter} = otel_exporter_logs_otlp:init(#{}),
        ok = otel_exporter_logs_otlp:shutdown(Exporter)
    after
        os:unsetenv("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL")
    end.

invalid_settings_are_refused(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    Invalid = [{scheduled_delay_ms, -1}, {scheduled_delay_ms, 1.5}, {max_queue_size, "10"},
               {max_export_batch_size, 0}],
    [?assertMatch({error, {handler_not_added, {invalid_config, [Setting]}}},
                  add_handler(HandlerId, maps:from_list([Setting]))) || Setting <- Invalid],
    ?assertEqual({error, {not_found, HandlerId}}, logger:get_handler_config(HandlerId)),
    ok = add_handler(HandlerId, #{level => warning, exporter => {?MODULE, {logs, self()}}}),
    try
        Pid = handler_pid(HandlerId),
        [?assertMatch({error, {invalid_config, [{Key, Value}]}},
                      logger:update_handler_config(HandlerId, Key, Value)) || {Key, Value} <- Invalid],
        timer:sleep(100),
        ?assert(is_process_alive(Pid)),
        emit(warning, <<"still exporting">>),
        ok = otel_log_handler:force_flush(HandlerId),
        receive {logs, Logs} -> ?assertEqual([<<"still exporting">>], bodies(Logs))
        after 5000 -> ct:fail(no_export) end
    after
        _ = logger:remove_handler(HandlerId)
    end.

infinite_queue_and_interval_are_accepted(_Config) ->
    HandlerId = ?FUNCTION_NAME,
    ok = add_handler(HandlerId, #{level => warning,
                                  exporter => {?MODULE, {logs, self()}},
                                  max_queue_size => infinity,
                                  scheduled_delay_ms => infinity}),
    try
        emit(warning, <<"exported on flush">>),
        ok = otel_log_handler:force_flush(HandlerId),
        receive {logs, Logs} -> ?assertEqual([<<"exported on flush">>], bodies(Logs))
        after 5000 -> ct:fail(no_export) end
    after
        _ = logger:remove_handler(HandlerId)
    end.

bodies(Logs) ->
    {Batch, _HandlerConfig} = Logs,
    lists:sort([body(Msg) || Events <- maps:values(Batch), #{msg := Msg} <- Events]).

%% --- helpers ---

handler_pid(HandlerId) ->
    whereis(list_to_atom("otel_log_handler_" ++ atom_to_list(HandlerId))).

child_id(HandlerId) ->
    [Id] = [Id || {{Handler, _} = Id, _, _, _} <- supervisor:which_children(opentelemetry_experimental_sup),
                  Handler =:= HandlerId],
    Id.

add_handler(HandlerId, Config) ->
    add_handler(HandlerId, Config, undefined).

add_handler(HandlerId, Config, Seen) ->
    logger:add_handler(HandlerId, otel_log_handler,
                       Config#{filters => [{suite_records, {fun ?MODULE:suite_records/2, Seen}}]}).

%% Other applications log too; the handlers under test only take this suite's records.
suite_records(LogEvent=#{meta := #{otel_log_handler_SUITE := true}}, Seen) ->
    case Seen of
        undefined -> ok;
        _ -> atomics:add(Seen, 1, 1)
    end,
    LogEvent;
suite_records(_LogEvent, _Seen) ->
    stop.

emit(Level, Msg) ->
    emit(Level, Msg, #{}).

emit(Level, Msg, Meta) ->
    logger:log(Level, Msg, Meta#{?MODULE => true}).

flush() ->
    receive
        {logs, _} -> flush()
    after
        0 -> ok
    end.

%% --- logger handler that forwards the log handler's drop reports to the test process ---
%% Kernel's default handler stops events whose domain is not under [otp], so the report carries none.
log(#{msg := {"OpenTelemetry log handler dropped ~b log records", [Dropped]},
      meta := Meta = #{otel_log_handler := true}}, #{config := #{test_pid := Pid}})
  when not is_map_key(domain, Meta) ->
    Pid ! {drop_report, Dropped};
log(_LogEvent, _Config) ->
    ok.

drop_report() ->
    receive
        {drop_report, Dropped} -> Dropped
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
init({Kind, Pid}) ->
    {ok, {Kind, Pid}}.

export({Batch, _}, _Resource, {counts, Pid}) ->
    Pid ! {exported, lists:sum([length(Events) || Events <- maps:values(Batch)])},
    ok;
export(Logs, _Resource, {Kind, Pid}) when Kind =:= replies ; Kind =:= crashing_shutdown ->
    Pid ! {export, self(), Logs},
    receive
        {export_result, Result} -> Result
    end;
export(Logs, _Resource, {logging, Pid}) ->
    emit(warning, <<"from the exporter">>),
    Pid ! {logs, Logs},
    ok;
export(_Logs, _Resource, {shutdowns, _Pid}) ->
    ok;
export(Logs, _Resource, Pid) ->
    Pid ! {logs, Logs},
    ok.

shutdown({shutdowns, Pid}) ->
    Pid ! exporter_shut_down,
    ok;
shutdown({crashing_shutdown, _Pid}) ->
    erlang:error(shutdown_failed);
shutdown(_) ->
    ok.
