%%%------------------------------------------------------------------------
%% Copyright 2024, OpenTelemetry Authors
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
%% @doc This module wraps all usage of the `ets' module so that the calls
%% can be type checked.
%% @end
%%%-------------------------------------------------------------------------
-module(otel_metrics_tables).

-export([instruments_tab/1,
         callbacks_tab/1,
         streams_tab/1,
         metrics_tab/1,
         exemplars_tab/1,

         insert_instrument/4,
         insert_stream/4,
         retire_stream/4,
         fold_streams/3,
         delete_retired_stream/4,
         series_attributes/3,
         lookup_row/2,
         insert_row/3,
         delete_row/3,
         insert_callback/4,
         callbacks/1,
         match_streams/3,
         foreach_instrument/2,
         lookup_instrument/3,
         lookup_sum_checkpoint/2,
         lookup_explicit_histogram_bucket_counts/5]).

-include_lib("opentelemetry_api_experimental/include/otel_metrics.hrl").
-include("otel_metrics.hrl").
-include("otel_view.hrl").

instruments_tab(Name) ->
    ets:new(list_to_atom(lists:concat([instruments, "_", Name])), [set,
                                                                   named_table,
                                                                   {keypos, 1},
                                                                   protected]).

callbacks_tab(Name) ->
    ets:new(list_to_atom(lists:concat([callbacks, "_", Name])), [set,
                                                                 named_table,
                                                                 {keypos, 1},
                                                                 protected]).

streams_tab(Name) ->
    ets:new(list_to_atom(lists:concat([streams, "_", Name])), [bag,
                                                               named_table,
                                                               {keypos, 1},
                                                               public]).

%% ordered by stream id, so a select on one stream's rows is a range scan
metrics_tab(Name) ->
    ets:new(list_to_atom(lists:concat([metrics, "_", Name])), [ordered_set,
                                                               named_table,
                                                               {keypos, 2},
                                                               public,
                                                               {write_concurrency, true}]).

exemplars_tab(Name) ->
    ets:new(list_to_atom(lists:concat([exemplars, "_", Name])), [ordered_set,
                                                                 named_table,
                                                                 {keypos, 1},
                                                                 public,
                                                                 {write_concurrency, true}]).

-spec insert_instrument(ets:table(), #meter{}, otel_instrument:name(), otel_instrument:t())
                       -> boolean().
insert_instrument(InstrumentsTab, Meter, Name, Instrument) ->
    ets:insert_new(InstrumentsTab, {{Meter, Name}, Instrument}).

-spec insert_stream(ets:table(), #meter{}, atom(), #stream{}) -> true.
insert_stream(StreamsTab, Meter, Name, Stream) ->
    ets:insert(StreamsTab, {{Meter, Name}, Stream}).

%% A retiring stream is out of the measurement path's lookup but stays for its
%% reader to collect once more, which then deletes it with `delete_retired_stream'.
-spec retire_stream(ets:table(), #meter{}, atom(), #stream{}) -> true.
retire_stream(StreamsTab, Meter, Name, Stream) ->
    true = ets:delete_object(StreamsTab, {{Meter, Name}, Stream}),
    ets:insert(StreamsTab, {{retiring, {Meter, Name}}, Stream}).

-spec fold_streams(fun((active | retiring, #stream{}, Acc) -> Acc), Acc, ets:table()) -> Acc.
fold_streams(Fun, Acc, StreamsTab) ->
    ets:foldl(fun({{retiring, _}, Stream}, A) -> Fun(retiring, Stream, A);
                 ({_, Stream}, A) -> Fun(active, Stream, A)
              end, Acc, StreamsTab).

-spec delete_retired_stream(ets:table(), ets:table(), ets:table(), #stream{}) -> ok.
delete_retired_stream(StreamsTab, MetricsTab, ExemplarsTab, Stream=#stream{id=Id,
                                                                           reader=ReaderId,
                                                                           instrument=#instrument{meter={_, Meter},
                                                                                                  name=Name}}) ->
    true = ets:delete_object(StreamsTab, {{retiring, {Meter, Name}}, Stream}),
    Rows = {Id, '_', ReaderId, '_'},
    _ = ets:select_delete(MetricsTab, [{Pattern, [], [true]} || Pattern <- row_patterns(Rows)]),
    delete_exemplars(ExemplarsTab, Rows).

%% the attributes of a stream's series that have a row in `Generation' or later
-spec series_attributes(ets:table(), #stream{}, integer()) -> [binary()].
series_attributes(MetricsTab, #stream{id=Id, reader=ReaderId}, Generation) ->
    lists:usort(ets:select(MetricsTab, [{Pattern, [{'>=', '$2', {const, Generation}}], ['$1']}
                                        || Pattern <- row_patterns({Id, '$1', ReaderId, '$2'})])).

-spec lookup_row(ets:table(), otel_aggregation:key()) -> [tuple()].
lookup_row(MetricsTab, Key) ->
    ets:lookup(MetricsTab, Key).

-spec insert_row(ets:table(), tuple(), otel_aggregation:key()) -> true.
insert_row(MetricsTab, Row, Key) ->
    ets:insert(MetricsTab, setelement(2, Row, Key)).

-spec delete_row(ets:table(), ets:table(), otel_aggregation:key()) -> ok.
delete_row(MetricsTab, ExemplarsTab, Key) ->
    true = ets:delete(MetricsTab, Key),
    delete_exemplars(ExemplarsTab, Key).

row_patterns(Key) ->
    [erlang:make_tuple(record_info(size, sum_aggregation), '_', [{1, sum_aggregation}, {2, Key}]),
     erlang:make_tuple(record_info(size, last_value_aggregation), '_', [{1, last_value_aggregation}, {2, Key}]),
     erlang:make_tuple(record_info(size, explicit_histogram_aggregation), '_',
                       [{1, explicit_histogram_aggregation}, {2, Key}])].

delete_exemplars(ExemplarsTab, Key) ->
    _ = ets:select_delete(ExemplarsTab, [{{Key, '_'}, [], [true]},
                                         {{{Key, '_'}, '_'}, [], [true]}]),
    ok.

-type callback() :: {otel_instrument:callback(), otel_instrument:callback_args(),
                      otel_instrument:t() | [otel_instrument:t()]}.

-spec insert_callback(ets:table(), otel_instrument:callback(), otel_instrument:callback_args(),
                      otel_instrument:t() | [otel_instrument:t()]) -> true.
insert_callback(CallbacksTab, Callback, CallbackArgs, Instruments) ->
    ets:insert(CallbacksTab, {{Callback, CallbackArgs, Instruments}}).

-spec callbacks(ets:table()) -> [callback()].
callbacks(CallbacksTab) ->
    [Callback || {Callback} <- ets:tab2list(CallbacksTab)].

-spec match_streams(ets:table(), #meter{}, atom()) -> [#stream{}].
match_streams(StreamsTab, Meter, Name) ->
    [S || [S] <- ets:match(StreamsTab, {{Meter, Name}, '$1'})].

foreach_instrument(InstrumentsTab, Fun) ->
    ets:foldl(fun({_, Instrument}, Acc) ->
                      Fun(Instrument),
                      Acc
              end, ok, InstrumentsTab).

-spec lookup_instrument(ets:table(), #meter{}, otel_instrument:name())
                       -> otel_instrument:t() | undefined.
lookup_instrument(InstrumentsTab, Meter, Name) ->
    try ets:lookup_element(InstrumentsTab, {Meter, Name}, 2) of
        Instrument ->
            Instrument
    catch
        _:_ ->
            undefined
    end.

-spec lookup_sum_checkpoint(ets:table(), otel_aggregation:key()) -> number().
lookup_sum_checkpoint(MetricsTab, Key) ->
    ets_lookup_element(MetricsTab, Key, #sum_aggregation.checkpoint, 0).

-spec lookup_explicit_histogram_bucket_counts(ets:table(), otel_aggregation:stream_id(), binary(), reference(), number()) -> counters:counters_ref().
lookup_explicit_histogram_bucket_counts(Table, StreamId, Attributes, ReaderId, Generation) ->
    ets_lookup_element(Table, {StreamId, Attributes, ReaderId, Generation}, #explicit_histogram_aggregation.bucket_counts, false).

-if(?OTP_RELEASE >= 26).
ets_lookup_element(Tab, Key, Pos, Default) ->
    ets:lookup_element(Tab, Key, Pos, Default).
-else.
ets_lookup_element(Tab, Key, Pos, Default) ->
    try
        ets:lookup_element(Tab, Key, Pos)
    catch
        error:badarg ->
            Default
    end.
-endif.
