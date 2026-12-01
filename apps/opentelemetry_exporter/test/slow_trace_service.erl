-module(slow_trace_service).

-export([export/2]).

export(Ctx, _Request) ->
    timer:sleep(6000),
    {ok, #{}, Ctx}.
