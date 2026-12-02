-module(otel_batch_processor_SUITE).

-compile(export_all).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

-include("otel_span.hrl").
-include_lib("opentelemetry_api/include/opentelemetry.hrl").

all() ->
    [exporting_timeout_test,
     check_table_size_test,
     no_exporter_stays_disabled_test,
     clearing_keeps_the_table_test,
     concurrent_writers_lose_nothing_test,
     every_scope_is_exported_test,
     span_written_during_export_is_exported_without_more_traffic_test,
     terminate_waits_for_the_runner_test,
     exporting_runner_timeout_test].

%% verifies that after the runner has to be killed for taking too long
%% that everything is still functional and the exporter does not crash
exporting_timeout_test(_Config) ->
    process_flag(trap_exit, true),

    {ok, Pid, _} = otel_batch_processor:start_link(#{name => test_processor,
                                                     resource => otel_resource:create([]),
                                                     exporter => ?MODULE,
                                                     exporting_timeout_ms => 1,
                                                     scheduled_delay_ms => 1}),

    receive
        {'EXIT', Pid, _} ->
            %% test is to ensure we don't hit this
            ct:fail(batch_processor_crash)
    after
        100 ->
            ok
    end.

check_table_size_test(_Config) ->
    MaxQueueSize = 10,
    CheckTableSizeMs = 1,
    {ok, _Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_check_size_test,
                                             resource => otel_resource:create([]),
                                             exporter => ?MODULE,
                                             exporting_timeout_ms => timer:minutes(10),
                                             %% long enough, so that it never happens during the test
                                             scheduled_delay_ms => timer:minutes(10),
                                             check_table_size_ms => CheckTableSizeMs,
                                             max_queue_size => MaxQueueSize}
                                          ),
    %% max_queue_size limit is not reached
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),
    lists:foreach(fun(_) ->
                          otel_batch_processor:on_end(generate_span(), #{reg_name => RegName})
                  end,
                  lists:seq(1, MaxQueueSize)),
    %% Wait for more than CheckTablesizeMS to be sure  check timeout occurred
    timer:sleep(CheckTableSizeMs * 5),
    dropped = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),

    otel_batch_processor:force_flush(#{reg_name => RegName}),
    %% force_flush is async, have to wait for some long enough time again,
    timer:sleep(CheckTableSizeMs * 10),
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}).

no_exporter_stays_disabled_test(_Config) ->
    CheckTableSizeMs = 1,
    {ok, _Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_no_exporter,
                                             resource => otel_resource:create([]),
                                             exporter => none,
                                             scheduled_delay_ms => timer:minutes(10),
                                             check_table_size_ms => CheckTableSizeMs}),
    timer:sleep(CheckTableSizeMs * 10),
    dropped = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}).

clearing_keeps_the_table_test(_Config) ->
    {ok, _Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_clearing,
                                             resource => otel_resource:create([]),
                                             exporter => ?MODULE,
                                             scheduled_delay_ms => timer:minutes(10)}),
    Self = self(),
    Reader = spawn_link(fun() -> read_table_until_stopped(Self, RegName, 0) end),
    lists:foreach(fun(_) ->
                          ok = gen_statem:call(RegName, {set_exporter, none}),
                          ok = otel_batch_processor:set_exporter(test_processor_clearing, ?MODULE, [])
                  end, lists:seq(1, 500)),
    Reader ! stop,
    receive
        {reader_failures, Failures} ->
            ?assertEqual(0, Failures)
    end.

read_table_until_stopped(Parent, RegName, Failures) ->
    receive
        stop ->
            Parent ! {reader_failures, Failures}
    after 0 ->
            Failures1 = try otel_batch_processor:current_tab_to_list(RegName) of
                            _ -> Failures
                        catch
                            error:badarg -> Failures + 1
                        end,
            read_table_until_stopped(Parent, RegName, Failures1)
    end.

concurrent_writers_lose_nothing_test(_Config) ->
    Exported = counters:new(1, [write_concurrency]),
    {ok, Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_concurrent_writers,
                                             resource => otel_resource:create([]),
                                             exporter => {?MODULE, {count, Exported}},
                                             max_queue_size => infinity,
                                             scheduled_delay_ms => 1}),
    Self = self(),
    Busy = [spawn_link(fun Spin() -> _ = generate_span(), Spin() end) || _ <- lists:seq(1, 16)],
    Writers = [spawn_opt(fun() ->
                                 Self ! {inserted, self(), insert_spans(RegName, scope(N rem 8), 5000, #{})}
                         end, [link, {priority, low}])
               || N <- lists:seq(1, 64)],
    Results = lists:foldl(fun(Writer, Acc) ->
                                  receive
                                      {inserted, Writer, Counts} ->
                                          maps:merge_with(fun(_, A, B) -> A + B end, Acc, Counts)
                                  end
                          end, #{}, Writers),
    [begin unlink(B), exit(B, kill) end || B <- Busy],
    true = unlink(Pid),
    ok = gen_statem:stop(RegName, shutdown, infinity),
    Inserted = maps:get(true, Results, 0),
    ?assertEqual(#{failed => #{}, lost => 0},
                 #{failed => maps:remove(true, Results), lost => Inserted - counters:get(Exported, 1)}).

every_scope_is_exported_test(_Config) ->
    {ok, _Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_every_scope,
                                             resource => otel_resource:create([]),
                                             exporter => {?MODULE, {notify, self()}},
                                             scheduled_delay_ms => timer:minutes(10)}),
    _ = insert_spans(RegName, scope(1), 10, #{}),
    _ = insert_spans(RegName, scope(2), 10, #{}),
    _ = insert_spans(RegName, scope(3), 10, #{}),
    otel_batch_processor:force_flush(#{reg_name => RegName}),
    receive
        {exported, Count} ->
            ?assertEqual(30, Count)
    end.

span_written_during_export_is_exported_without_more_traffic_test(_Config) ->
    {ok, _Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_quiet,
                                             resource => otel_resource:create([]),
                                             exporter => {?MODULE, {gate, self()}},
                                             scheduled_delay_ms => 1}),
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),
    receive
        {exporting, Runner, 1} ->
            true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),
            Runner ! continue
    end,
    receive
        {exporting, NextRunner, Count} ->
            NextRunner ! continue,
            ?assertEqual(1, Count)
    end.

terminate_waits_for_the_runner_test(_Config) ->
    Exported = counters:new(1, [write_concurrency]),
    ok = logger:add_handler(?FUNCTION_NAME, ?MODULE, #{level => error, config => #{pid => self()}}),
    {ok, Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                           #{name => test_processor_terminate,
                                             resource => otel_resource:create([]),
                                             exporter => {?MODULE, {count, Exported}},
                                             max_queue_size => infinity,
                                             scheduled_delay_ms => timer:minutes(10)}),
    lists:foreach(fun(N) -> insert_spans(RegName, scope(N), 500, #{}) end, lists:seq(1, 200)),
    otel_batch_processor:force_flush(#{reg_name => RegName}),
    true = unlink(Pid),
    ok = gen_statem:stop(RegName, shutdown, infinity),
    ok = logger:remove_handler(?FUNCTION_NAME),

    Logged = receive
                 {logged, Event} -> Event
             after 0 ->
                 none
             end,
    ?assertEqual({100000, none}, {counters:get(Exported, 1), Logged}).

insert_spans(_RegName, _Scope, 0, Counts) ->
    Counts;
insert_spans(RegName, Scope, N, Counts) ->
    Result = otel_batch_processor:on_end(generate_span(Scope), #{reg_name => RegName}),
    insert_spans(RegName, Scope, N - 1, maps:update_with(Result, fun(C) -> C + 1 end, 1, Counts)).


scope(N) ->

    #instrumentation_scope{name = integer_to_binary(N)}.

exporting_runner_timeout_test(_Config) ->
    process_flag(trap_exit, true),

    {ok, Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                          #{name => test_processor1,
                                            resource => otel_resource:create([]),
                                            exporter => {?MODULE, hang},
                                            exporting_timeout_ms => 1,
                                            scheduled_delay_ms => 1}),

    %% Insert a few spans to make sure runner process will be spawned and killed
    %% because it hangs for 10 minutes (see export/3 below)
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),

    receive
        {'EXIT', Pid, _} ->
            %% test is to ensure we don't hit this
            ct:fail(batch_processor_crash)
    after
        200 ->
            ok
    end,
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}).

%% exporter behaviour

init(Config) ->
    {ok, Config}.

export(Tab, _Resource, {count, Exported}) ->
    counters:add(Exported, 1, traverse_count(Tab)),
    success;
export(Tab, _Resource, {notify, Pid}) ->
    Pid ! {exported, traverse_count(Tab)},
    success;
export(Tab, _Resource, {gate, Pid}) ->
    Pid ! {exporting, self(), traverse_count(Tab)},
    receive
        continue ->
            success
    end;
export(_Tab, _Resource, hang) ->
    timer:sleep(timer:minutes(10));
export(_Tab, _Resource, _) ->
    success.

shutdown(_) ->
    ok.

traverse_count(Tab) ->
    traverse_count(Tab, ets:first(Tab), 0).

traverse_count(_Tab, '$end_of_table', Count) ->
    Count;
traverse_count(Tab, Key, Count) ->
    traverse_count(Tab, ets:next(Tab, Key), Count + length(ets:lookup(Tab, Key))).

%% logger handler

log(Event, #{config := #{pid := Pid}}) ->
    Pid ! {logged, Event}.

%% helpers

generate_span() ->
    generate_span(#instrumentation_scope{name = <<"test">>}).

generate_span(InstrumentationScope) ->
    StartTime = opentelemetry:timestamp(),
    EndTime = opentelemetry:timestamp(),
    #span{trace_id = otel_id_generator:generate_trace_id(),
          span_id = otel_id_generator:generate_span_id(),
          name = <<"test_span">>,
          start_time = StartTime,
          end_time = EndTime,
          trace_flags = 1,
          is_recording = true,
          parent_span_is_remote = undefined,
          attributes = otel_attributes:new([], 128, 128),
          events = otel_events:new(128, 128, 128),
          links = otel_links:new([], 128, 128, 128),
          tracestate = otel_tracestate:new([]),
          instrumentation_scope = InstrumentationScope}.
