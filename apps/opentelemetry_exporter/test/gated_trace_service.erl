-module(gated_trace_service).

-export([export/2]).

export(Ctx, #{resource_spans := ResourceSpans}) ->
    Count = lists:sum([length(Spans) || #{scope_spans := ScopeSpans} <- ResourceSpans,
                                        #{spans := Spans} <- ScopeSpans]),
    persistent_term:get(?MODULE) ! {exported, Count, self()},
    receive
        continue -> {ok, #{}, Ctx}
    end.
