-module(otel_ctx_SUITE).

-compile(export_all).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

-include("opentelemetry.hrl").
-include("otel_tracer.hrl").

all() ->
    [task_parents_on_caller_span,
     concurrent_tasks_parent_on_caller_span,
     task_sets_values_on_inherited_ctx,
     nested_task_reaches_first_caller_with_ctx,
     nested_task_stops_at_nearest_caller_with_ctx,
     task_with_own_ctx_is_untouched,
     no_callers_is_empty_ctx,
     callers_without_ctx_is_empty_ctx,
     callers_are_looked_up_once,
     task_detached_to_undefined_does_not_inherit_again,
     task_cleared_does_not_inherit,
     task_attached_then_detached_does_not_inherit_later,
     task_with_ctx_does_not_inherit_later,
     task_detached_first_does_not_inherit_later,
     task_after_reverse_propagated_query_still_inherits,
     task_with_ctx_keeps_callers_ctx_from_its_start,
     task_with_dead_direct_caller_inherits_nothing,
     task_with_non_pid_caller_inherits_nothing,
     task_with_remote_pid_caller_inherits_nothing,
     task_attaching_empty_ctx_drops_callers_logger_metadata,
     task_setting_own_span_first_logs_own_span,
     removing_current_span_drops_logger_metadata,
     task_under_caller_that_looked_up_nothing_inherits_nothing,
     task_under_caller_that_cleared_inherits_nothing,
     task_under_caller_detached_to_undefined_inherits_nothing,
     writing_without_changing_span_leaves_logger_metadata].

init_per_suite(Config) ->
    application:load(opentelemetry_api),
    opentelemetry:set_default_tracer({otel_tracer_noop, []}),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_, Config) ->
    otel_ctx:clear(),
    Config.

end_per_testcase(_, _Config) ->
    otel_ctx:clear(),
    logger:unset_process_metadata(),
    ok.

task_parents_on_caller_span(_Config) ->
    SpanCtx = caller_span(),
    #{otel_trace_id := HexTraceId, otel_span_id := HexSpanId} = otel_span:hex_span_ctx(SpanCtx),

    {CurrentSpanCtx, ChildSpanCtx, Metadata} =
        run_task(fun() ->
                         {?current_span_ctx, ?start_span(<<"child">>), logger:get_process_metadata()}
                 end),

    ?assertEqual(SpanCtx, CurrentSpanCtx),
    ?assertEqual(SpanCtx#span_ctx.trace_id, ChildSpanCtx#span_ctx.trace_id),
    ?assertEqual(SpanCtx#span_ctx.span_id, ChildSpanCtx#span_ctx.span_id),
    ?assertMatch(#{otel_trace_id := HexTraceId, otel_span_id := HexSpanId}, Metadata).

concurrent_tasks_parent_on_caller_span(_Config) ->
    SpanCtx = caller_span(),

    Refs = [async(fun() -> ?current_span_ctx end) || _ <- lists:seq(1, 5)],

    ?assertEqual(lists:duplicate(5, SpanCtx), [await(Ref) || Ref <- Refs]).

task_sets_values_on_inherited_ctx(_Config) ->
    SpanCtx = caller_span(),
    CallerCtx = otel_ctx:get_current(),

    TaskCtx = run_task(fun() ->
                               otel_ctx:set_value(task_key, task_value),
                               otel_ctx:get_current()
                       end),

    ?assertEqual(CallerCtx#{task_key => task_value}, TaskCtx),
    ?assertEqual(SpanCtx, otel_tracer:current_span_ctx(TaskCtx)),
    ?assertEqual(CallerCtx, otel_ctx:get_current()).

nested_task_reaches_first_caller_with_ctx(_Config) ->
    SpanCtx = caller_span(),

    ?assertEqual(SpanCtx, run_task(fun() ->
                                           run_task(fun() -> ?current_span_ctx end)
                                   end)).

nested_task_stops_at_nearest_caller_with_ctx(_Config) ->
    _ = caller_span(),
    MiddleSpanCtx = otel_tracer:from_remote_span(3, 4, 1),

    ?assertEqual(MiddleSpanCtx, run_task(fun() ->
                                                 otel_ctx:attach(otel_tracer:set_current_span(otel_ctx:new(), MiddleSpanCtx)),
                                                 run_task(fun() -> ?current_span_ctx end)
                                         end)).

task_with_own_ctx_is_untouched(_Config) ->
    _ = caller_span(),
    OwnCtx = otel_ctx:set_value(otel_ctx:new(), own_key, own_value),

    ?assertEqual(OwnCtx, run_task(fun() ->
                                          otel_ctx:attach(OwnCtx),
                                          otel_ctx:get_current()
                                  end)).

no_callers_is_empty_ctx(_Config) ->
    _ = caller_span(),
    Self = self(),
    Ref = make_ref(),

    proc_lib:spawn_link(fun() ->
                                Self ! {Ref, {otel_ctx:get_current(), ?current_span_ctx, logger:get_process_metadata()}}
                        end),

    ?assertEqual({#{}, undefined, undefined}, await(Ref)).

callers_without_ctx_is_empty_ctx(_Config) ->
    ?assertEqual({#{}, undefined, undefined},
                 run_task(fun() ->
                                  {otel_ctx:get_current(), ?current_span_ctx, logger:get_process_metadata()}
                          end)).

callers_are_looked_up_once(_Config) ->
    Self = self(),
    Task = proc_lib:spawn_link(fun() ->
                                       put('$callers', [Self]),
                                       receive go -> ok end,
                                       lists:foreach(fun(_) ->
                                                             Token = otel_ctx:attach(#{key => value}),
                                                             otel_ctx:detach(Token),
                                                             #{} = otel_ctx:get_current(),
                                                             undefined = otel_ctx:get_value(key)
                                                     end, lists:seq(1, 100)),
                                       Self ! {self(), done}
                               end),
    erlang:trace_pattern({erlang, process_info, 2}, true, [local]),
    erlang:trace(Task, true, [call]),
    try
        Task ! go,
        receive {Task, done} -> ok after 5000 -> ct:fail(timeout) end,
        ?assertEqual(1, length(process_info_calls(Task, Self)))
    after
        erlang:trace_pattern({erlang, process_info, 2}, false, [local])
    end.

task_detached_to_undefined_does_not_inherit_again(_Config) ->
    SpanCtx = caller_span(),

    ?assertEqual({SpanCtx, #{}, undefined}, run_task(fun() ->
                                                             Inherited = ?current_span_ctx,
                                                             otel_ctx:detach(undefined),
                                                             {Inherited, otel_ctx:get_current(), logger:get_process_metadata()}
                                                     end)).

task_cleared_does_not_inherit(_Config) ->
    _ = caller_span(),

    ?assertEqual(#{}, run_task(fun() ->
                                       otel_ctx:clear(),
                                       otel_ctx:get_current()
                               end)).

task_attached_then_detached_does_not_inherit_later(_Config) ->
    otel_ctx:set_value(key, caller_v1),

    ?assertEqual(caller_v1, run_task_after_caller_changes(fun() ->
                                                                  Token = otel_ctx:attach(#{own => 1}),
                                                                  otel_ctx:detach(Token)
                                                          end)).

task_with_ctx_does_not_inherit_later(_Config) ->
    otel_ctx:set_value(key, caller_v1),

    ?assertEqual(caller_v1, run_task_after_caller_changes(fun() ->
                                                                  otel_ctx:with_ctx(#{own => 1}, fun() -> ok end)
                                                          end)).

task_detached_first_does_not_inherit_later(_Config) ->
    otel_ctx:set_value(key, caller_v1),

    ?assertEqual(undefined, run_task_after_caller_changes(fun() ->
                                                                  otel_ctx:detach(undefined)
                                                          end)).

task_after_reverse_propagated_query_still_inherits(_Config) ->
    SpanCtx = caller_span(),

    ?assertEqual({SpanCtx, SpanCtx}, run_task(fun() ->
                                                      [Caller | _] = get('$callers'),
                                                      {{dictionary, _}, Parent} =
                                                          erlang:process_info(Caller, {dictionary, '$__current_otel_ctx'}),
                                                      Token = otel_ctx:attach(Parent),
                                                      QueryParent = ?current_span_ctx,
                                                      otel_ctx:detach(Token),
                                                      {QueryParent, ?current_span_ctx}
                                              end)).

task_with_ctx_keeps_callers_ctx_from_its_start(_Config) ->
    SpanCtx = caller_span(),
    CallerCtx = otel_ctx:get_current(),
    OwnSpanCtx = otel_tracer:from_remote_span(5, 6, 1),
    Self = self(),

    {Task, Ref} = spawn_task(fun() ->
                                     otel_ctx:with_ctx(otel_tracer:set_current_span(otel_ctx:new(), OwnSpanCtx),
                                                       fun() -> ok end),
                                     Self ! {self(), ready},
                                     receive go -> ok end,
                                     {otel_ctx:get_current(), logger:get_process_metadata()}
                             end),
    await_ready(Task),
    otel_tracer:set_current_span(otel_tracer:from_remote_span(7, 8, 1)),
    Task ! go,

    {TaskCtx, Metadata} = await(Ref),
    ?assertEqual(CallerCtx, TaskCtx),
    ?assertEqual(otel_span:hex_span_ctx(SpanCtx), Metadata).

task_with_dead_direct_caller_inherits_nothing(_Config) ->
    _ = caller_span(),
    Self = self(),

    {Middle, MiddleRef} = spawn_task(fun() ->
                                             {Grandchild, _} =
                                                 spawn_task(fun() ->
                                                                    receive go -> ok end,
                                                                    Self ! {self(), {otel_ctx:get_current(),
                                                                                     logger:get_process_metadata()}}
                                                            end),
                                             Grandchild
                                     end),
    MonitorRef = monitor(process, Middle),
    Grandchild = await(MiddleRef),
    receive {'DOWN', MonitorRef, process, Middle, _} -> ok after 5000 -> ct:fail(timeout) end,
    Grandchild ! go,

    ?assertEqual({#{}, undefined},
                 receive {Grandchild, Result} -> Result after 5000 -> ct:fail(timeout) end).

task_with_non_pid_caller_inherits_nothing(_Config) ->
    _ = caller_span(),
    Self = self(),
    Ref = make_ref(),

    proc_lib:spawn_link(fun() ->
                                put('$callers', [registered_name, Self]),
                                Self ! {Ref, otel_ctx:get_current()}
                        end),

    ?assertEqual(#{}, await(Ref)).

task_with_remote_pid_caller_inherits_nothing(_Config) ->
    _ = caller_span(),
    Self = self(),
    Ref = make_ref(),
    Node = atom_to_binary('remote@nohost'),
    RemotePid = binary_to_term(<<131, 88, 119, (byte_size(Node)), Node/binary, 1:32, 0:32, 1:32>>),

    proc_lib:spawn_link(fun() ->
                                put('$callers', [RemotePid, Self]),
                                Self ! {Ref, otel_ctx:get_current()}
                        end),

    ?assertEqual('remote@nohost', node(RemotePid)),
    ?assertEqual(#{}, await(Ref)).

task_attaching_empty_ctx_drops_callers_logger_metadata(_Config) ->
    _ = caller_span(),

    ?assertEqual({undefined, undefined},
                 run_task(fun() ->
                                  otel_ctx:attach(otel_ctx:new()),
                                  {?current_span_ctx, logger:get_process_metadata()}
                          end)).

task_setting_own_span_first_logs_own_span(_Config) ->
    _ = caller_span(),
    OwnSpanCtx = otel_tracer:from_remote_span(5, 6, 1),

    ?assertEqual({OwnSpanCtx, otel_span:hex_span_ctx(OwnSpanCtx)},
                 run_task(fun() ->
                                  otel_tracer:set_current_span(OwnSpanCtx),
                                  {?current_span_ctx, logger:get_process_metadata()}
                          end)).

removing_current_span_drops_logger_metadata(_Config) ->
    SpanCtx = caller_span(),
    [SpanKey] = maps:keys(otel_tracer:set_current_span(otel_ctx:new(), SpanCtx)),

    otel_ctx:remove(SpanKey),

    ?assertEqual({undefined, undefined}, {?current_span_ctx, logger:get_process_metadata()}).

task_under_caller_that_looked_up_nothing_inherits_nothing(_Config) ->
    Self = self(),

    {Middle, Ref} = spawn_task(fun() ->
                                       #{} = otel_ctx:get_current(),
                                       Self ! {self(), ready},
                                       receive go -> ok end,
                                       run_task(fun() ->
                                                        {otel_ctx:get_current(), logger:get_process_metadata()}
                                                end)
                               end),
    await_ready(Middle),
    _ = caller_span(),
    Middle ! go,

    ?assertEqual({#{}, undefined}, await(Ref)).

task_under_caller_that_cleared_inherits_nothing(_Config) ->
    _ = caller_span(),

    ?assertEqual({#{}, undefined}, run_task(fun() ->
                                                    otel_ctx:clear(),
                                                    run_task(fun() ->
                                                                     {otel_ctx:get_current(), logger:get_process_metadata()}
                                                             end)
                                            end)).

writing_without_changing_span_leaves_logger_metadata(_Config) ->
    _ = caller_span(),
    logger:set_process_metadata(#{own => metadata}),

    otel_ctx:set_value(key, value),
    otel_ctx:remove(key),
    otel_ctx:attach(otel_ctx:get_current()),

    ?assertEqual(#{own => metadata}, logger:get_process_metadata()).

task_under_caller_detached_to_undefined_inherits_nothing(_Config) ->
    _ = caller_span(),

    ?assertEqual({#{}, undefined}, run_task(fun() ->
                                                    otel_ctx:detach(undefined),
                                                    run_task(fun() ->
                                                                     {otel_ctx:get_current(), logger:get_process_metadata()}
                                                             end)
                                            end)).

run_task_after_caller_changes(Before) ->
    Self = self(),
    {Task, Ref} = spawn_task(fun() ->
                                     Before(),
                                     Self ! {self(), ready},
                                     receive go -> ok end,
                                     otel_ctx:get_value(key)
                             end),
    await_ready(Task),
    otel_ctx:set_value(key, caller_v2),
    Task ! go,
    await(Ref).

await_ready(Task) ->
    receive
        {Task, ready} ->
            ok
    after 5000 ->
            ct:fail(timeout)
    end.

process_info_calls(Task, Caller) ->
    receive
        {trace, Task, call, {erlang, process_info, [Caller, _]}} ->
            [Caller | process_info_calls(Task, Caller)]
    after 100 ->
            []
    end.

caller_span() ->
    SpanCtx = otel_tracer:from_remote_span(1, 2, 1),
    otel_tracer:set_current_span(SpanCtx),
    SpanCtx.

run_task(Fun) ->
    await(async(Fun)).

async(Fun) ->
    {_Task, Ref} = spawn_task(Fun),
    Ref.

spawn_task(Fun) ->
    Caller = self(),
    Callers = case get('$callers') of
                  undefined -> [];
                  Pids -> Pids
              end,
    Ref = make_ref(),
    Task = proc_lib:spawn_link(fun() ->
                                       put('$callers', [Caller | Callers]),
                                       Caller ! {Ref, Fun()}
                               end),
    {Task, Ref}.

await(Ref) ->
    receive
        {Ref, Result} ->
            Result
    after 5000 ->
            ct:fail(timeout)
    end.
