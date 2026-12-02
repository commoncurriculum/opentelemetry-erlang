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

-type callback() :: {otel_instrument:callback(), otel_instrument:callback_args(),
                     otel_instrument:t() | [otel_instrument:t()]}.

-type series() :: {otel_aggregation:stream_id(), binary()}.

%% `fed' maps each series to the callbacks whose observations were aggregated
%% into it; `raised' maps each observable stream to the callbacks observing it
%% that raised.
-type observations() :: #{fed := #{series() => [callback()]},
                          raised := #{otel_aggregation:stream_id() => [callback()]}}.

-export_type([callback/0,
              series/0,
              observations/0]).

-spec run_callbacks([callback()], reference(), ets:table(), ets:table(), ets:table()) -> observations().
run_callbacks(Callbacks, ReaderId, StreamTab, MetricsTab, ExemplarsTab) ->
    lists:foldl(fun(Callback={Fun, Args, Instruments}, Observations=#{fed := Fed, raised := Raised}) ->
                        case observe(Fun, Args, Instruments) of
                            {ok, Results, Ctx} ->
                                Series = handle_callback_observations(Ctx, Results, Instruments, StreamTab,
                                                                      MetricsTab, ExemplarsTab, ReaderId),
                                Observations#{fed := add_callback(Callback, Series, Fed)};
                            error ->
                                Streams = [Id || #instrument{meter={_, Meter}, name=Name, kind=Kind} <- instruments(Instruments),
                                                 Kind =:= ?KIND_OBSERVABLE_COUNTER orelse
                                                     Kind =:= ?KIND_OBSERVABLE_GAUGE orelse
                                                     Kind =:= ?KIND_OBSERVABLE_UPDOWNCOUNTER,
                                                 #stream{id=Id} <- reader_streams(StreamTab, Meter, Name, ReaderId)],
                                Observations#{raised := add_callback(Callback, Streams, Raised)}
                        end
                end, #{fed => #{}, raised => #{}}, Callbacks).

add_callback(Callback, Keys, Map) ->
    lists:foldl(fun(Key, Acc) ->
                        maps:update_with(Key, fun(Callbacks) -> lists:usort([Callback | Callbacks]) end,
                                         [Callback], Acc)
                end, Map, Keys).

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

reader_streams(StreamTab, Meter, Name, ReaderId) ->
    [Stream || Stream=#stream{reader=Id} <- otel_metrics_tables:match_streams(StreamTab, Meter, Name),
               Id =:= ReaderId].

handle_callback_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId)
  when is_list(Instruments) ->
    handle_instruments_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId);
handle_callback_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId) ->
    %% when not a list of instruments it isn't expecting named observation
    %% results so we use handle_instrument instead of handle_instruments
    %% but we can't type that correctly so have to use a `fixme'
    %% eqwalizer:fixme can maybe do better typing
    handle_instrument_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId).

%% lookup Streams for Instrument and aggregate each observation
-spec handle_instrument_observations(otel_ctx:t(), [otel_instrument:observation()], otel_instrument:t(),
                                     ets:table(), ets:table(), ets:table(), reference()) -> [series()].
handle_instrument_observations(Ctx, Results, #instrument{meter={_, Meter},
                                                         name=Name},
                               StreamTab, MetricsTab, ExemplarsTab, ReaderId) ->
    lists:append([handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Results)
                  || Stream <- reader_streams(StreamTab, Meter, Name, ReaderId)]).

%% handle results for a multi-instrument callback
-spec handle_instruments_observations(otel_ctx:t(),
                                      dynamic(), [otel_instrument:t()],
                                      ets:table(), ets:table(), ets:table(), reference()) -> [series()].
handle_instruments_observations(_Ctx, [], _Instruments, _StreamTab, _MetricsTab, _ExemplarsTab, _ReaderId) ->
    [];
handle_instruments_observations(Ctx, [{InstrumentName, Results} | Rest], Instruments,
                                StreamTab, MetricsTab, ExemplarsTab, ReaderId) ->
    Series = case lists:keyfind(InstrumentName, #instrument.name, Instruments) of
                 false ->
                     ?LOG_DEBUG("Unknown Instrument ~p used in metric callback", [InstrumentName]),
                     [];
                 Instrument ->
                     handle_instrument_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId)
             end,
    Series ++ handle_instruments_observations(Ctx, Rest, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId);
handle_instruments_observations(Ctx, [Result | Rest], Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId) ->
    ?LOG_DEBUG("Each multi-instrument callback result must be a tuple of "
               "type {atom(), [{number(), map()}]} but got ~p", [Result]),
    handle_instruments_observations(Ctx, Rest, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId);
handle_instruments_observations(_Ctx, Results, _Instruments, _StreamTab, _MetricsTab, _ExemplarsTab, _ReaderId) ->
    ?LOG_DEBUG("Multi-instrument callback result must be a list of type "
               "[{atom(), [{number(), map()}]}] but got ~p", [Results]),
    [].


%% update aggregation for each observation
handle_observations(_Ctx, _MetricsTab, _ExemplarsTab, _Stream, []) ->
    [];
handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream=#stream{id=Id}, [{Number, Attributes} | Rest])
  when is_number(Number),
       is_map(Attributes) ->
    SeriesAttributes = otel_aggregation:maybe_init_aggregate(Ctx, MetricsTab, ExemplarsTab, Stream, Number, Attributes),
    [{Id, SeriesAttributes} | handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Rest)];
handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, [Result | Rest]) ->
    ?LOG_DEBUG("Each metric callback result must be of type {number(), map()} but got ~p", [Result]),
    handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Rest);
handle_observations(_Ctx, _MetricsTab, _ExemplarsTab, _Stream, Result) ->
    ?LOG_DEBUG("Metric callback return must be a list of type [{number(), map()}] or "
               "[{atom(), [{number(), map()}]}] but got ~p", [Result]),
    [].
