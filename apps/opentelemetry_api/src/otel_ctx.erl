%%%------------------------------------------------------------------------
%% Copyright 2019, OpenTelemetry Authors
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
%% @doc Ctx is responsible for propagating values within a process that
%% are associated with a particular Trace or set of Baggage.
%% `OpenTelemetry.Tracer' and `OpenTelemetry.Baggage' handle updating
%% the Context.
%%
%% Functions in this module include variants that explicitly take a `Ctx'
%% argument and variants that implicitly use the <i>current context</i>, which is
%% the context stored in the process dictionary.
%%
%% The first time a process with no current context, such as a task started
%% with Elixir's `Task', reads or writes the current context, it inherits the
%% current context of the first process in its `$callers' that has one, and
%% attaches it. It walks past callers that are alive without a context, but
%% stops at a caller that has exited or is not a local pid and inherits
%% nothing. It never looks at its `$callers' again. So a task whose direct
%% caller has exited before the task first uses its context starts a new
%% trace; such code should capture the context and attach it explicitly.
%% @end
%%%-------------------------------------------------------------------------
-module(otel_ctx).

-export([new/0,
         set_value/2,
         set_value/3,
         get_value/1,
         get_value/2,
         get_value/3,
         remove/1,
         remove/2,
         clear/0,
         clear/1,

         attach/1,
         detach/1,
         with_ctx/2,
         get_current/0,

         text_map_extractor/2,
         text_map_injector/2,
         text_map_extractor_fun/3,
         text_map_injector_fun/3]).

-type t() :: map() | undefined.
%% A context map.

-type key() :: term().
%% A context key.

-type value() :: term().
%% A context value.

%% at this time the "token" is actually the context map itself
-opaque token() :: t().
%% An opaque token that represents a context.

-export_type([t/0,
              token/0,
              key/0,
              value/0
            ]).

-define(CURRENT_CTX, '$__current_otel_ctx').
%% process_info on another process is a signal round trip, so a process looks
%% at its `$callers' once, even when none of them has a context.
-define(CALLERS_LOOKED_UP, '$__otel_ctx_callers_looked_up').

%% @doc Creates a new context.
-spec new() -> t().
new() ->
    #{}.

%% @doc Sets a value in the current context under the given key.
-spec set_value(term(), term()) -> ok.
set_value(Key, Value) ->
    case erlang:get(?CURRENT_CTX) of
        undefined ->
            put_current(set_value(inherit_callers_ctx(), Key, Value));
        Ctx ->
            erlang:put(?CURRENT_CTX, set_value(Ctx, Key, Value))
    end,
    ok.

%% @doc Sets a value in the given context under the given key.
%%
%% Returns the updated context.
-spec set_value(t(), term(), term()) -> t().
set_value(Ctx, Key, Value) when is_map(Ctx) ->
    Ctx#{Key => Value};
set_value(_, Key, Value) ->
    #{Key => Value}.

%% @doc Gets a value from the current context under the given key.
-spec get_value(term()) -> dynamic().
get_value(Key) ->
    get_value(current(), Key, undefined).

%% @doc Gets a value from the current context under the given key, or returns the default value
%% if the key is not present in the current context.
-spec get_value(term(), term()) -> dynamic().
get_value(Key, Default) ->
    get_value(current(), Key, Default).

%% @doc Gets a value from the given context under the given key, or returns the default value
%% if the key is not present in the given context or if `Ctx' is `undefined'.
-spec get_value(t(), term(), term()) -> dynamic().
get_value(undefined, _Key, Default) ->
    Default;
get_value(Ctx, Key, Default) when is_map(Ctx) ->
    maps:get(Key, Ctx, Default);
get_value(_, _, Default) ->
    Default.

%% @doc Removes all key-value pairs from the current context.
%%
%% The process does not inherit a context from its `$callers' afterwards.
-spec clear() -> ok.
clear() ->
    mark_callers_looked_up(),
    update_logger_process_metadata(undefined),
    erlang:erase(?CURRENT_CTX),
    ok.

%% @doc Removes all key-value pairs from the given context.
%%
%% Returns an empty context.
-spec clear(t()) -> t().
clear(_Ctx) ->
    new().

%% @doc Removes the value under the given key from the current context.
-spec remove(term()) -> ok.
remove(Key) ->
    case current() of
        Map when is_map(Map) ->
            erlang:put(?CURRENT_CTX, maps:remove(Key, Map)),
            ok;
        _ ->
            ok
    end.

%% @doc Removes the value under the given key from the given context.
%%
%% Returns the updated context.
-spec remove(t(), term()) -> t().
remove(Ctx, Key) when is_map(Ctx) ->
    maps:remove(Key, Ctx);
remove(_, _) ->
    new().

%% @doc Returns the current context.
-spec get_current() -> map().
get_current() ->
    case current() of
        Map when is_map(Map) ->
            Map;
        _ ->
            #{}
    end.

%% @doc Attaches the given context to the current process.
%%
%% Essentially, this sets `Ctx' as the <i>current context</i>
%% .
%%
%% A process that has not used its context yet first inherits the one of its
%% `$callers', so detaching the returned token restores the inherited context.
-spec attach(t()) -> token().
attach(Ctx) ->
    Token = stored_or_inherited(),
    put_current(Ctx),
    Token.

%% @doc Detaches the given context from the current process.
%%
%% The process does not inherit a context from its `$callers' afterwards.
-spec detach(token()) -> t() | undefined.
detach(Token) ->
    %% at this time `Token' is a context
    put_current(Token).

%% @doc Attaches a context and runs a function, detaching the context at the end.
%%
%% Returns the detached context.
-spec with_ctx(t(), fun(() -> term())) -> {term(), t()}.
with_ctx(Ctx, Fun) ->
    Token = otel_ctx:attach(Ctx),
    try
        Result = Fun(),
        {Result, otel_ctx:detach(Token)}
    catch
        C:T:S ->
            otel_ctx:detach(Token),
            erlang:raise(C, T, S)
    end.


%% Extractor and Injector setup functions

%% @private
text_map_extractor(Key, FromText) ->
    {fun ?MODULE:text_map_extractor_fun/3, {Key, FromText}}.

%% @private
text_map_extractor_fun(TextMap, Key, FromText) ->
    New = FromText(TextMap, ?MODULE:get_value(Key, #{})),
    ?MODULE:set_value(Key, New).

%% @private
text_map_injector(Key, ToText) ->
    {fun ?MODULE:text_map_injector_fun/3, {Key, ToText}}.

%% @private
text_map_injector_fun(TextMap, Key, ToText) ->
    TextMap ++ ToText(?MODULE:get_value(Key, undefined)).

%%

put_current(undefined) ->
    mark_callers_looked_up(),
    update_logger_process_metadata(undefined),
    erlang:put(?CURRENT_CTX, undefined);
put_current(Ctx) ->
    update_logger_process_metadata(Ctx),
    erlang:put(?CURRENT_CTX, Ctx).

mark_callers_looked_up() ->
    case erlang:get(?CALLERS_LOOKED_UP) of
        undefined ->
            erlang:put(?CALLERS_LOOKED_UP, true);
        true ->
            true
    end.

%% A writer logs the context it stores, so only a read logs an inherited one.
current() ->
    case erlang:get(?CURRENT_CTX) of
        undefined ->
            log_inherited(inherit_callers_ctx());
        Ctx ->
            Ctx
    end.

stored_or_inherited() ->
    case erlang:get(?CURRENT_CTX) of
        undefined ->
            inherit_callers_ctx();
        Ctx ->
            Ctx
    end.

log_inherited(undefined) ->
    undefined;
log_inherited(Ctx) ->
    update_logger_process_metadata(Ctx),
    Ctx.

inherit_callers_ctx() ->
    case {erlang:get('$callers'), erlang:get(?CALLERS_LOOKED_UP)} of
        {[_ | _] = Callers, undefined} ->
            mark_callers_looked_up(),
            store_inherited(callers_ctx(Callers));
        _ ->
            undefined
    end.

store_inherited(undefined) ->
    undefined;
store_inherited(Ctx) ->
    erlang:put(?CURRENT_CTX, Ctx),
    Ctx.

%% Past a dead caller the next ancestor's current context belongs to whatever
%% it is doing now, not to the work that started this process.
callers_ctx([Pid | Rest]) when is_pid(Pid), node(Pid) =:= node() ->
    case process_ctx(Pid) of
        Ctx when is_map(Ctx) ->
            Ctx;
        dead ->
            undefined;
        _ ->
            callers_ctx(Rest)
    end;
callers_ctx(_) ->
    undefined.

%% `{dictionary, Key}' arrived in OTP 26.2, which `?OTP_RELEASE' cannot tell apart from 26.0.
-if(?OTP_RELEASE >= 27).
process_ctx(Pid) ->
    case erlang:process_info(Pid, {dictionary, ?CURRENT_CTX}) of
        {{dictionary, ?CURRENT_CTX}, Ctx} ->
            Ctx;
        undefined ->
            dead
    end.
-else.
process_ctx(Pid) ->
    case erlang:process_info(Pid, dictionary) of
        {dictionary, Dictionary} ->
            proplists:get_value(?CURRENT_CTX, Dictionary);
        undefined ->
            dead
    end.
-endif.

update_logger_process_metadata(Ctx) ->
    otel_tracer:update_logger_process_metadata(Ctx).
