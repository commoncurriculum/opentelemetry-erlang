%%%------------------------------------------------------------------------
%% Copyright 2026, OpenTelemetry Authors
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
%% @doc A series fed by a callback that raised can't be exported without that
%% callback's part. The collection leaves it out and keeps the row it last
%% exported, so the next collection's delta is taken from that value. Every
%% other series of the stream is exported as usual.
%%
%% Which callbacks fed a series in the collection that last exported it is
%% kept by the reader. A series with no such record, as after the reader
%% restarts, is left out whenever a callback observing its stream raised.
%% @end
%%%-------------------------------------------------------------------------
-module(otel_observation_gaps).

-export([collect/6,
         fed/3]).

-include("otel_view.hrl").

-type fed() :: #{otel_observables:series() => [otel_observables:callback()]}.

-export_type([fed/0]).

%% collects `Stream' without the series left out, and returns those series
-spec collect(ets:table(), ets:table(), #stream{}, integer(), fed(), otel_observables:observations())
             -> {tuple(), [otel_observables:series()]}.
collect(MetricsTab, ExemplarsTab, Stream=#stream{reader=ReaderId,
                                                 aggregation_module=AggregationModule},
        Generation, Fed, Observations) ->
    Skipped = skipped(MetricsTab, Stream, Generation, Fed, Observations),
    Baselines = [begin
                     Key = {Id, Attributes, ReaderId, Generation},
                     ok = otel_metrics_tables:delete_row(MetricsTab, ExemplarsTab, Key),
                     {Key, otel_metrics_tables:lookup_row(MetricsTab, {Id, Attributes, ReaderId, Generation - 1})}
                 end || {Id, Attributes} <- Skipped],
    Data = AggregationModule:collect(MetricsTab, ExemplarsTab, Stream, Generation),
    _ = [otel_metrics_tables:insert_row(MetricsTab, Row, Key) || {Key, [Row]} <- Baselines],
    {Data, Skipped}.

skipped(MetricsTab, Stream=#stream{id=Id}, Generation, Fed, #{raised := Raised}) ->
    case maps:find(Id, Raised) of
        error ->
            [];
        {ok, RaisedCallbacks} ->
            [Series || Attributes <- otel_metrics_tables:series_attributes(MetricsTab, Stream, Generation - 1),
                       Series <- [{Id, Attributes}],
                       fed_by_any(maps:find(Series, Fed), RaisedCallbacks)]
    end.

fed_by_any({ok, Callbacks}, RaisedCallbacks) ->
    lists:any(fun(Callback) -> lists:member(Callback, RaisedCallbacks) end, Callbacks);
fed_by_any(error, _RaisedCallbacks) ->
    true.

%% the callbacks that fed each series in the collection that last exported it
-spec fed(fed(), otel_observables:observations(), [otel_observables:series()]) -> fed().
fed(Fed, #{fed := Observed}, Skipped) ->
    maps:merge(maps:without(Skipped, Observed), maps:with(Skipped, Fed)).
