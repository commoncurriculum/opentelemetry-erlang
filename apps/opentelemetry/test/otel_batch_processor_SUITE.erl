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
                          ok = otel_batch_processor:set_exporter(test_processor_clearing, none, []),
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

exporting_runner_timeout_test(_Config) ->
    process_flag(trap_exit, true),

    {ok, Pid, #{reg_name := RegName}} = otel_batch_processor:start_link(
                                          #{name => test_processor1,
                                            resource => otel_resource:create([]),
                                            exporter => ?MODULE,
                                            exporting_timeout_ms => 1,
                                            scheduled_delay_ms => 1}),

    %% Insert a few spans to make sure runner process will be spawned and killed
    %% because it hangs for 10 minutes (see export/4 below)
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),
    true = otel_batch_processor:on_end(generate_span(), #{reg_name => RegName}),

    receive
        {'EXIT', Pid, _} ->
            %% test is to ensure we don't hit this
            ct:fail(batch_processor_crash)
    after
        200 ->
            ok
    end.

%% exporter behaviour

init(_) ->
    {ok, []}.

export(_, _, _, _) ->
    timer:sleep(timer:minutes(10)).

shutdown(_) ->
    ok.

%% helpers

generate_span() ->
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
          instrumentation_scope = #instrumentation_scope{name = <<"test">>}}.
