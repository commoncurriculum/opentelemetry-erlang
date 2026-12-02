%%%------------------------------------------------------------------------
%% Copyright 2023, OpenTelemetry Authors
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
-module(otel_observables).

-export([run_callbacks/5]).

-include_lib("kernel/include/logger.hrl").
-include_lib("opentelemetry_api_experimental/include/otel_metrics.hrl").
-include("otel_view.hrl").
-include("otel_metrics.hrl").
-include_lib("opentelemetry_api/include/otel_ctx.hrl").

-type callbacks() :: [{otel_instrument:callback(), otel_instrument:callback_args(),
                       otel_instrument:t() | [otel_instrument:t()]}].

-type instrument_key() :: {#meter{}, otel_instrument:name()}.

-export_type([instrument_key/0]).

%% Every callback runs before any observation is aggregated, so an observable
%% instrument with a callback that raised gets no rows this collection: a
%% series another callback reports can't be exported without that callback's
%% part. Returns those instruments' `{Meter, Name}' keys.
-spec run_callbacks(callbacks(), reference(), ets:table(), ets:table(), ets:table()) -> [instrument_key()].
run_callbacks(Callbacks, ReaderId, StreamTab, MetricsTab, ExemplarsTab) ->
    Observed = [{Instruments, observe(Callback, CallbackArgs, Instruments)}
                || {Callback, CallbackArgs, Instruments} <- Callbacks],
    Raised = lists:usort([{Meter, Name} || {Instruments, error} <- Observed,
                                           #instrument{meter={_, Meter}, name=Name, kind=Kind} <- instruments(Instruments),
                                           Kind =:= ?KIND_OBSERVABLE_COUNTER orelse
                                               Kind =:= ?KIND_OBSERVABLE_GAUGE orelse
                                               Kind =:= ?KIND_OBSERVABLE_UPDOWNCOUNTER]),
    _ = [handle_callback_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised)
         || {Instruments, {ok, Results, Ctx}} <- Observed],
    Raised.

observe(Callback, CallbackArgs, Instruments) ->
    try ?with_ctx(otel_ctx:new(), fun() -> Callback(CallbackArgs) end) of
        {Results, Ctx} ->
            {ok, Results, Ctx}
    catch
        Class:Reason:Stacktrace ->
            ?LOG_WARNING("Metric callback for ~p raised ~p:~p, skipping its observations~n~p",
                         [[Name || #instrument{name=Name} <- instruments(Instruments)],
                          Class, Reason, Stacktrace]),
            error
    end.

instruments(Instruments) when is_list(Instruments) ->
    Instruments;
instruments(Instrument) ->
    [Instrument].

handle_callback_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised)
  when is_list(Instruments) ->
    handle_instruments_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised);
handle_callback_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised) ->
    %% when not a list of instruments it isn't expecting named observation
    %% results so we use handle_instrument instead of handle_instruments
    %% but we can't type that correctly so have to use a `fixme'
    %% eqwalizer:fixme can maybe do better typing
    handle_instrument_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised).

%% lookup Streams for Instrument and aggregate each observation
-spec handle_instrument_observations(otel_ctx:t(), [otel_instrument:observation()], otel_instrument:t(),
                                     ets:table(), ets:table(), ets:table(), reference(),
                                     [instrument_key()]) -> ok.
handle_instrument_observations(Ctx, Results, #instrument{meter={_, Meter},
                                                         name=Name},
                               StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised) ->
    Streams = case lists:member({Meter, Name}, Raised) of
                  true -> [];
                  false -> otel_metrics_tables:match_streams(StreamTab, Meter, Name)
              end,
    _ = [handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Results)
         || #stream{reader=Id}=Stream <- Streams,
            Id =:= ReaderId],
    ok.

%% handle results for a multi-instrument callback
-spec handle_instruments_observations(otel_ctx:t(),
                                      dynamic(), [otel_instrument:t()],
                                      ets:table(), ets:table(), ets:table(), reference(),
                                      [instrument_key()]) -> ok.
handle_instruments_observations(_Ctx, [], _Instruments, _StreamTab, _MetricsTab, _ExemplarsTab, _ReaderId, _Raised) ->
    ok;
handle_instruments_observations(Ctx, [{InstrumentName, Results} | Rest], Instruments,
                                StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised) ->
    case lists:keyfind(InstrumentName, #instrument.name, Instruments) of
        false ->
            ?LOG_DEBUG("Unknown Instrument ~p used in metric callback", [InstrumentName]);
        Instrument ->
            handle_instrument_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised)
    end,
    handle_instruments_observations(Ctx, Rest, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised);
handle_instruments_observations(Ctx, [Result | Rest], Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised) ->
    ?LOG_DEBUG("Each multi-instrument callback result must be a tuple of "
               "type {atom(), [{number(), map()}]} but got ~p", [Result]),
    handle_instruments_observations(Ctx, Rest, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Raised);
handle_instruments_observations(_Ctx, Results, _Instruments, _StreamTab, _MetricsTab, _ExemplarsTab, _ReaderId, _Raised) ->
    ?LOG_DEBUG("Multi-instrument callback result must be a list of type "
               "[{atom(), [{number(), map()}]}] but got ~p", [Results]),
    ok.


%% update aggregation for each observation
handle_observations(_Ctx, _MetricsTab, _ExemplarsTab, _Stream, []) ->
    ok;
handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, [{Number, Attributes} | Rest])
  when is_number(Number),
       is_map(Attributes) ->
    _ = otel_aggregation:maybe_init_aggregate(Ctx, MetricsTab, ExemplarsTab, Stream, Number, Attributes),
    handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Rest);
handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, [Result | Rest]) ->
    ?LOG_DEBUG("Each metric callback result must be of type {number(), map()} but got ~p", [Result]),
    handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Rest);
handle_observations(_Ctx, _MetricsTab, _ExemplarsTab, _Stream, Result) ->
    ?LOG_DEBUG("Metric callback return must be a list of type [{number(), map()}] or "
               "[{atom(), [{number(), map()}]}] but got ~p", [Result]),
    ok.
