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

-export([run_callbacks/6]).

-include_lib("kernel/include/logger.hrl").
-include_lib("opentelemetry_api_experimental/include/otel_metrics.hrl").
-include("otel_view.hrl").
-include_lib("opentelemetry_api/include/otel_ctx.hrl").

-type callback() :: {otel_instrument:callback(), otel_instrument:callback_args(),
                     otel_instrument:t() | [otel_instrument:t()]}.
-type series() :: [{atom(), binary()}].
-type callback_series() :: #{callback() => series()}.

-export_type([series/0,
              callback_series/0]).

%% Call each callback and aggregate its observations. Returns the series each
%% callback observed, and the series of the callbacks that raised: those keep
%% their previous values, since a raise is not a series going away.
-spec run_callbacks([callback()], reference(), ets:table(), ets:table(), ets:table(), callback_series())
                   -> {callback_series(), series()}.
run_callbacks(Callbacks, ReaderId, StreamTab, MetricsTab, ExemplarsTab, PreviousSeries) ->
    lists:foldl(fun(Callback={Fun, Args, Instruments}, {SeriesAcc, CarryAcc}) ->
                        case observe(Fun, Args, Instruments) of
                            {ok, Results, Ctx} ->
                                Series = handle_callback_observations(Ctx, Results, Instruments,
                                                                      StreamTab, MetricsTab, ExemplarsTab, ReaderId),
                                {SeriesAcc#{Callback => Series}, CarryAcc};
                            error ->
                                Previous = maps:get(Callback, PreviousSeries, []),
                                {SeriesAcc#{Callback => Previous}, Previous ++ CarryAcc}
                        end
                end, {#{}, []}, Callbacks).

observe(Fun, Args, Instruments) ->
    try ?with_ctx(otel_ctx:new(), fun() -> Fun(Args) end) of
        {Results, Ctx} ->
            {ok, Results, Ctx}
    catch
        Class:Reason:Stacktrace ->
            ?LOG_WARNING("Metric callback for ~p raised ~p:~p, skipping its observations~n~p",
                         [instrument_names(Instruments), Class, Reason, Stacktrace]),
            error
    end.

instrument_names(Instruments) when is_list(Instruments) ->
    [Name || #instrument{name=Name} <- Instruments];
instrument_names(#instrument{name=Name}) ->
    [Name].

handle_callback_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId)
  when is_list(Instruments) ->
    handle_instruments_observations(Ctx, Results, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, []);
handle_callback_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId) ->
    %% when not a list of instruments it isn't expecting named observation
    %% results so we use handle_instrument instead of handle_instruments
    %% but we can't type that correctly so have to use a `fixme'
    %% eqwalizer:fixme can maybe do better typing
    handle_instrument_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId).

%% lookup Streams for Instrument and aggregate each observation
-spec handle_instrument_observations(otel_ctx:t(), [otel_instrument:observation()], otel_instrument:t(),
                                     ets:table(), ets:table(), ets:table(), reference()) -> series().
handle_instrument_observations(Ctx, Results, #instrument{meter={_, Meter},
                                                         name=Name},
                               StreamTab, MetricsTab, ExemplarsTab, ReaderId) ->
    try ets:lookup_element(StreamTab, {Meter, Name}, 2) of
        Streams ->
            lists:append([handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Results, [])
                          || #stream{reader=Id}=Stream <- Streams,
                             Id =:= ReaderId])
    catch
        error:badarg ->
            %% no Views for this Instrument, so nothing to do
            []
    end.

%% handle results for a multi-instrument callback
-spec handle_instruments_observations(otel_ctx:t(),
                                      dynamic(), [otel_instrument:t()],
                                      ets:table(), ets:table(), ets:table(), reference(), series()) -> series().
handle_instruments_observations(_Ctx, [], _Instruments, _StreamTab, _MetricsTab, _ExemplarsTab, _ReaderId, Acc) ->
    Acc;
handle_instruments_observations(Ctx, [{InstrumentName, Results} | Rest], Instruments,
                                StreamTab, MetricsTab, ExemplarsTab, ReaderId, Acc) ->
    Series = case lists:keyfind(InstrumentName, #instrument.name, Instruments) of
                 false ->
                     ?LOG_DEBUG("Unknown Instrument ~p used in metric callback", [InstrumentName]),
                     [];
                 Instrument ->
                     handle_instrument_observations(Ctx, Results, Instrument, StreamTab, MetricsTab, ExemplarsTab, ReaderId)
             end,
    handle_instruments_observations(Ctx, Rest, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Series ++ Acc);
handle_instruments_observations(Ctx, [Result | Rest], Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Acc) ->
    ?LOG_DEBUG("Each multi-instrument callback result must be a tuple of "
               "type {atom(), [{number(), map()}]} but got ~p", [Result]),
    handle_instruments_observations(Ctx, Rest, Instruments, StreamTab, MetricsTab, ExemplarsTab, ReaderId, Acc);
handle_instruments_observations(_Ctx, Results, _Instruments, _StreamTab, _MetricsTab, _ExemplarsTab, _ReaderId, Acc) ->
    ?LOG_DEBUG("Multi-instrument callback result must be a list of type "
               "[{atom(), [{number(), map()}]}] but got ~p", [Results]),
    Acc.


%% update aggregation for each observation
handle_observations(_Ctx, _MetricsTab, _ExemplarsTab, _Stream, [], Acc) ->
    Acc;
handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, [{Number, Attributes} | Rest], Acc)
  when is_number(Number),
       is_map(Attributes) ->
    _ = otel_aggregation:maybe_init_aggregate(Ctx, MetricsTab, ExemplarsTab, Stream, Number, Attributes),
    handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Rest, add_series(Stream, Attributes, Acc));
handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, [Result | Rest], Acc) ->
    ?LOG_DEBUG("Each metric callback result must be of type {number(), map()} but got ~p", [Result]),
    handle_observations(Ctx, MetricsTab, ExemplarsTab, Stream, Rest, Acc);
handle_observations(_Ctx, _MetricsTab, _ExemplarsTab, _Stream, Result, Acc) ->
    ?LOG_DEBUG("Metric callback return must be a list of type [{number(), map()}] or "
               "[{atom(), [{number(), map()}]}] but got", [Result]),
    Acc.

%% only streams that forget unreported series move to a new generation each collection
add_series(Stream=#stream{name=Name, forget=true}, Attributes, Acc) ->
    [{Name, otel_aggregation:attributes_key(Stream, Attributes)} | Acc];
add_series(_Stream, _Attributes, Acc) ->
    Acc.
