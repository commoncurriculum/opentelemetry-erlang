-module(otel_metrics_SUITE).

-compile(export_all).

%% These tests deliberately exercise malformed callback/config values and a failed lookup.
-eqwalizer({nowarn_function, bad_observable_return/1}).
-eqwalizer({nowarn_function, advisory_params/1}).
-eqwalizer({nowarn_function, fail_name_instrument_lookup/1}).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

-include("otel_test_utils.hrl").
-include_lib("opentelemetry_api_experimental/include/otel_metrics.hrl").
-include_lib("opentelemetry_api_experimental/include/otel_meter.hrl").
-include("otel_view.hrl").
-include("otel_metrics.hrl").
-include("otel_metric_exemplar.hrl").
-include_lib("opentelemetry_api/include/otel_tracer.hrl").

-define(assertSumReceive(Name, Description, Unit, Datapoints),
        (fun() ->
                 receive
                     {otel_metric, #metric{name=MetricName,
                                           description=MetricDescription,
                                           unit=MetricUnit,
                                           data=#sum{datapoints=MetricDatapoints}}}
                       when MetricName =:= Name ->
                         ?assertEqual(Description, MetricDescription),
                         ?assertEqual(Unit, MetricUnit),
                         ?assertEqual(Description, MetricDescription),

                         SortedDatapoints =
                             lists:sort([{MetricValue, MetricAttributes} ||
                                            #datapoint{value=MetricValue,
                                                       attributes=MetricAttributes,
                                                       start_time=StartTime,
                                                       time=Time} <- MetricDatapoints, StartTime =< Time]),
                         ?assert(is_subset(Datapoints, SortedDatapoints), SortedDatapoints)
                 after
                     5000 ->
                         ct:fail({metric_receive_timeout, ?LINE})
                 end
         end)()).

-define(assertSumExemplarReceive(Name, Description, Unit, Datapoints),
        (fun() ->
                 receive
                     {otel_metric, #metric{name=MetricName,
                                           description=MetricDescription,
                                           unit=MetricUnit,
                                           data=#sum{datapoints=MetricDatapoints}}}
                       when MetricName =:= Name ->
                         ?assertEqual(Description, MetricDescription),
                         ?assertEqual(Unit, MetricUnit),
                         ?assertEqual(Description, MetricDescription),

                         SortedDatapoints =
                             lists:sort([{MetricValue, MetricAttributes, [{ExemplarValue, FilteredAttributes}]} ||
                                            #datapoint{value=MetricValue,
                                                       attributes=MetricAttributes,
                                                       start_time=StartTime,
                                                       time=Time,
                                                       exemplars=[#exemplar{value=ExemplarValue,
                                                                           filtered_attributes=FilteredAttributes}]} <- MetricDatapoints, StartTime =< Time]),

                         ?assert(is_subset(Datapoints, SortedDatapoints), SortedDatapoints)
                 after
                     5000 ->
                         ct:fail({metric_receive_timeout, ?LINE})
                 end
         end)()).

-define(assertLastValueReceive(Name, Description, Unit, Datapoints),
        (fun() ->
                 receive
                     {otel_metric, #metric{name=MetricName,
                                           description=MetricDescription,
                                           unit=MetricUnit,
                                           data=#gauge{datapoints=MetricDatapoints}}}
                       when MetricName =:= Name ->
                         ?assertEqual(Description, MetricDescription),
                         ?assertEqual(Unit, MetricUnit),
                         ?assertEqual(Description, MetricDescription),

                         SortedDatapoints =
                             lists:sort([{MetricValue, MetricAttributes} ||
                                            #datapoint{value=MetricValue,
                                                       attributes=MetricAttributes,
                                                       start_time=StartTime,
                                                       time=Time} <- MetricDatapoints, StartTime =< Time]),
                         ?assert(is_subset(Datapoints, SortedDatapoints), SortedDatapoints)
                 after
                     5000 ->
                         ct:fail({metric_receive_timeout, ?LINE})
                 end
         end)()).

-define(assertNotReceive(Name, Description, Unit),
        (fun() ->
                 receive
                     {otel_metric, M=#metric{name=MetricName,
                                             description=MetricDescription,
                                             unit=MetricUnit}}
                       when MetricName =:= Name,
                            MetricDescription =:= Description,
                            MetricUnit =:= Unit ->
                         ct:fail({metric_received, M})
                 after
                     50 ->
                         ok
                 end
         end)()).

all() ->
    [default_view, provider_test, view_creation_test, wildcard_view, counter_add, multiple_readers,
     explicit_histograms, delta_explicit_histograms, delta_counter, cumulative_counter,
     kill_reader, kill_server, observable_counter, observable_updown_counter, observable_gauge,
     multi_instrument_callback, multi_instrument_callback_macros,
     using_macros, float_counter, float_updown_counter, float_histogram,
     sync_filtered_attributes, a_view_added_later_matches_like_a_configured_one,
     async_filtered_attributes, delta_observable_counter,
     bad_observable_return, raising_observable_callback, raising_delta_observable_callback,
     raising_callback_does_not_export_a_dropped_series, raising_callback_raises_again,
     raising_multi_instrument_callback, raising_after_reader_restart,
     raising_callback_merged_by_attribute_keys, raising_cumulative_callback_merged_by_attribute_keys,
     raising_cumulative_callback_on_the_same_series, raising_cumulative_updown_callback_merged_by_attribute_keys,
     raising_gauge_callback_merged_by_attribute_keys, raising_callback_with_delta_and_cumulative_readers,
     raising_callback_beside_a_sync_counter_in_another_meter, raising_callback_renamed_onto_a_sync_counter,
     raising_callback_beside_a_wildcard_drop_view, raising_cumulative_callback_beside_a_wildcard_drop_view,
     sync_counter_in_a_raising_callback, random_raises_export_the_observed_total,
     two_views_with_the_same_name_keep_their_own_series,
     default_resource, histogram_aggregation_options, advisory_params,
     sync_delta_histogram, async_cumulative_page_faults, async_delta_page_faults,
     async_attribute_removal, sync_cumulative_histogram, simple_fixed_exemplars,
     float_simple_fixed_exemplars, explicit_histogram_exemplars, trace_based_exemplars,
     observable_exemplars, simple_producer, fail_name_instrument_lookup,
     force_flush_outlasting_the_call_timeout, callback_registered_before_a_reader_registers,
     repeated_callback_registration_converges, measurement_recorded_as_the_application_starts,
     a_view_added_later_keeps_unexported_delta_increments, a_view_added_later_keeps_the_cumulative_total,
     a_retired_stream_leaves_no_exemplars, raising_callback_keeps_a_monotonic_delta_non_negative,
     raising_gauge_callback_keeps_a_healthy_callbacks_series,
     raising_histogram_callback_keeps_a_healthy_callbacks_series,
     raising_callback_leaves_no_exemplars, restarting_the_reader_supervisor_keeps_each_readers_rows,
     collect_grows_linearly_with_streams, a_stream_retired_during_a_collection_is_exported_once_more,
     exemplar_collect_grows_linearly_with_streams
    ].

init_per_suite(Config) ->
    application:load(opentelemetry_experimental),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(provider_test, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers,
                             [#{module => otel_metric_reader,
                                config => #{exporter => {otel_metric_exporter_pid, self()},
                                            default_temporality_mapping => default_temporality_mapping()}}]),
    ok = application:set_env(opentelemetry_experimental, views,
                             [#{selector => #{instrument_name => a_counter},
                                aggregation_module => otel_aggregation_sum},
                              #{name => view_a,
                                selector => #{instrument_name => a_counter},
                                aggregation_module => otel_aggregation_sum},
                              #{name => view_b,
                                selector => #{instrument_name => a_counter},
                                aggregation_module => otel_aggregation_sum},
                              #{name => view_c,
                                selector => #{instrument_name => a_counter}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(multiple_readers, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers,
                             [#{module => otel_metric_reader,
                                config => #{exporter => {otel_metric_exporter_pid, self()},
                                            default_temporality_mapping => default_temporality_mapping()}},
                              #{module => otel_metric_reader,
                                config => #{exporter => {otel_metric_exporter_pid, self()},
                                            default_temporality_mapping => default_temporality_mapping(),
                                            default_aggregation_mapping =>
                                                #{?KIND_COUNTER => otel_aggregation_drop}}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(delta_counter, Config) ->
    application:load(opentelemetry_experimental),

    %% delta is the default for a counter with sum aggregation
    %% so no need to set any temporality mapping in the reader
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()}}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(cumulative_counter, Config) ->
    CumulativeCounterTemporality = maps:put(?KIND_COUNTER, ?TEMPORALITY_CUMULATIVE, default_temporality_mapping()),
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping =>
                                                                                     CumulativeCounterTemporality}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(delta_explicit_histograms, Config) ->
    DeltaHistogramTemporality = maps:put(?KIND_HISTOGRAM, ?TEMPORALITY_DELTA, default_temporality_mapping()),
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping =>
                                                                                     DeltaHistogramTemporality}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(sync_delta_histogram, Config) ->
    DeltaHistogramTemporality = maps:put(?KIND_HISTOGRAM, ?TEMPORALITY_DELTA, default_temporality_mapping()),
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping =>
                                                                                     DeltaHistogramTemporality}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(sync_cumulative_histogram, Config) ->
    DeltaHistogramTemporality = maps:put(?KIND_HISTOGRAM, ?TEMPORALITY_CUMULATIVE, default_temporality_mapping()),
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping =>
                                                                                     DeltaHistogramTemporality}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(async_cumulative_page_faults, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()}}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(async_delta_page_faults, Config) ->
    DeltaCounterTemporality = maps:put(?KIND_OBSERVABLE_COUNTER, ?TEMPORALITY_DELTA, default_temporality_mapping()),
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping =>
                                                                                     DeltaCounterTemporality}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(Delta, Config) when Delta =:= raising_delta_observable_callback;
                                     Delta =:= raising_callback_does_not_export_a_dropped_series;
                                     Delta =:= raising_callback_raises_again;
                                     Delta =:= raising_multi_instrument_callback;
                                     Delta =:= raising_callback_merged_by_attribute_keys;
                                     Delta =:= raising_after_reader_restart;
                                     Delta =:= raising_callback_beside_a_sync_counter_in_another_meter;
                                     Delta =:= raising_callback_renamed_onto_a_sync_counter;
                                     Delta =:= raising_callback_beside_a_wildcard_drop_view;
                                     Delta =:= random_raises_export_the_observed_total;
                                     Delta =:= two_views_with_the_same_name_keep_their_own_series;
                                     Delta =:= raising_callback_keeps_a_monotonic_delta_non_negative ->
    init_per_testcase(delta_observable_counter, Config);
init_per_testcase(Cumulative, Config) when Cumulative =:= a_view_added_later_keeps_the_cumulative_total;
                                           Cumulative =:= collect_grows_linearly_with_streams ->
    init_per_testcase(cumulative_counter, Config);
init_per_testcase(Exemplars, Config) when Exemplars =:= a_retired_stream_leaves_no_exemplars;
                                          Exemplars =:= raising_callback_leaves_no_exemplars ->
    init_per_testcase(observable_exemplars, Config);
init_per_testcase(exemplar_collect_grows_linearly_with_streams, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, exemplars_enabled, true),
    ok = application:set_env(opentelemetry_experimental, exemplar_filter, always_on),
    init_per_testcase(cumulative_counter, Config);
init_per_testcase(a_stream_retired_during_a_collection_is_exported_once_more, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers,
                             [#{module => otel_metric_reader,
                                config => #{exporter => {otel_metric_exporter_pid, self()},
                                            default_temporality_mapping =>
                                                maps:put(?KIND_COUNTER, ?TEMPORALITY_CUMULATIVE, default_temporality_mapping()),
                                            default_aggregation_mapping =>
                                                maps:put(?KIND_COUNTER, retire_on_collect_aggregation,
                                                         otel_aggregation:default_mapping())}}]),
    {ok, _} = application:ensure_all_started(opentelemetry_experimental),
    Config;
init_per_testcase(raising_callback_with_delta_and_cumulative_readers, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers,
                             [#{module => otel_metric_reader,
                                config => #{exporter => {otel_metric_exporter_pid, {Tag, self()}},
                                            default_temporality_mapping =>
                                                maps:put(?KIND_OBSERVABLE_COUNTER, Temporality, default_temporality_mapping())}}
                              || {Tag, Temporality} <- [{delta, ?TEMPORALITY_DELTA}, {cumulative, ?TEMPORALITY_CUMULATIVE}]]),
    {ok, _} = application:ensure_all_started(opentelemetry_experimental),
    Config;
init_per_testcase(delta_observable_counter, Config) ->
    DeltaObservableCounterTemporality = maps:put(?KIND_OBSERVABLE_COUNTER, ?TEMPORALITY_DELTA, default_temporality_mapping()),
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping =>
                                                                                     DeltaObservableCounterTemporality}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(simple_fixed_exemplars, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),

    ok = application:set_env(opentelemetry_experimental, exemplars_enabled, true),
    ok = application:set_env(opentelemetry_experimental, exemplar_filter, always_on),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(float_simple_fixed_exemplars, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),

    ok = application:set_env(opentelemetry_experimental, exemplars_enabled, true),
    ok = application:set_env(opentelemetry_experimental, exemplar_filter, always_on),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(explicit_histogram_exemplars, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),

    ok = application:set_env(opentelemetry_experimental, exemplars_enabled, true),
    ok = application:set_env(opentelemetry_experimental, exemplar_filter, always_on),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(trace_based_exemplars, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),

    ok = application:set_env(opentelemetry_experimental, exemplars_enabled, true),
    ok = application:set_env(opentelemetry_experimental, exemplar_filter, trace_based),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(observable_exemplars, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),

    ok = application:set_env(opentelemetry_experimental, exemplars_enabled, true),
    ok = application:set_env(opentelemetry_experimental, exemplar_filter, always_on),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(simple_producer, Config) ->
    application:load(opentelemetry_experimental),

    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),
    ok = application:set_env(opentelemetry_experimental, metric_producers, [simple_metric_producer]),
    {ok, _} = application:ensure_all_started(opentelemetry_experimental),

    Config;
init_per_testcase(force_flush_outlasting_the_call_timeout, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers,
                             [#{module => otel_metric_reader,
                                config => #{exporter => {?MODULE, {blocking, self()}},
                                            default_temporality_mapping => default_temporality_mapping()}}]),
    {ok, _} = application:ensure_all_started(opentelemetry_experimental),
    Config;
init_per_testcase(_, Config) ->
    application:load(opentelemetry_experimental),
    ok = application:set_env(opentelemetry_experimental, readers, [#{module => otel_metric_reader,
                                                                     config => #{exporter => {otel_metric_exporter_pid, self()},
                                                                                 default_temporality_mapping => default_temporality_mapping()}}]),

    {ok, _} = application:ensure_all_started(opentelemetry_experimental),


    Config.

end_per_testcase(_, _Config) ->
    ok = application:stop(opentelemetry_experimental),
    application:unload(opentelemetry_experimental),
    ok.

reader_sup() ->
    [{_, ProviderSup, _, _}] = supervisor:which_children(otel_meter_provider_sup),
    {_, ReaderSup, _, _} = lists:keyfind(otel_metric_reader_sup, 1, supervisor:which_children(ProviderSup)),
    ReaderSup.

default_resource(_Config) ->
    Resource = otel_meter_provider:resource(),

    ?assertMatch(#{'process.executable.name' := <<"erl">>},
                 otel_attributes:map(otel_resource:attributes(Resource))),

    ok.

default_temporality_mapping() ->
    #{
        ?KIND_COUNTER => ?TEMPORALITY_DELTA,
        ?KIND_OBSERVABLE_COUNTER => ?TEMPORALITY_CUMULATIVE,
        ?KIND_UPDOWN_COUNTER => ?TEMPORALITY_DELTA,
        ?KIND_OBSERVABLE_UPDOWNCOUNTER => ?TEMPORALITY_CUMULATIVE,
        ?KIND_HISTOGRAM => ?TEMPORALITY_DELTA,
        ?KIND_OBSERVABLE_GAUGE => ?TEMPORALITY_CUMULATIVE
    }.

using_macros(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = m_counter,
    CounterDesc = <<"macro made counter description">>,
    CounterUnit = kb,

    Counter = ?create_counter(CounterName, #{description => CounterDesc,
                                             unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, otel_meter:lookup_instrument(Meter, CounterName)),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?counter_add(CounterName, 5, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(m_counter, <<"macro made counter description">>, kb,
                      [{12, #{<<"c">> => <<"b">>}}]),

    ok.

float_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = f_counter,
    CounterDesc = <<"macro made counter description">>,
    CounterUnit = kb,

    _Counter = ?create_counter(CounterName, #{description => CounterDesc,
                                              unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, ?counter_add(CounterName, 10.3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?counter_add(CounterName, 5.5, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?counter_add(CounterName, 5, #{<<"c">> => <<"b">>})),

    %% without attributes
    ?assertEqual(ok, ?counter_add(CounterName, 1.2, #{})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2.1, #{})),

    %% negative values are discarded
    ?assertEqual(ok, ?counter_add(CounterName, -2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, -2, #{})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(f_counter, <<"macro made counter description">>, kb,
                      [{3.3, #{}}, {20.8, #{<<"c">> => <<"b">>}}]),

    ok.

float_updown_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = f_counter,
    CounterDesc = <<"macro made updown counter description">>,
    CounterUnit = kb,

    _Counter = ?create_updown_counter(CounterName, #{description => CounterDesc,
                                                     unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_updown_counter:add(Ctx, Meter, CounterName, 10.5, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?updown_counter_add(CounterName, -5.5, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?updown_counter_add(CounterName, 5, #{<<"c">> => <<"b">>})),

    %% without attributes
    ?assertEqual(ok, ?updown_counter_add(CounterName, 1.2, #{})),
    ?assertEqual(ok, otel_updown_counter:add(Ctx, Meter, CounterName, 2.1, #{})),


    otel_meter_server:force_flush(),

    ?assertSumReceive(f_counter, <<"macro made updown counter description">>, kb,
                      [{3.3, #{}}, {10.0, #{<<"c">> => <<"b">>}}]),

    ok.

float_histogram(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = f_histogram,
    CounterDesc = <<"macro made histogram description">>,
    CounterUnit = kb,

    _Counter = ?create_histogram(CounterName, #{description => CounterDesc,
                                                unit => CounterUnit}),
    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, 10.3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, 10.3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?histogram_record(CounterName, 5.5, #{<<"c">> => <<"b">>})),

    %% without attributes
    ?assertEqual(ok, ?histogram_record(CounterName, 1.2, #{})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, 2.1, #{})),

    %% negative values are discarded
    ?assertEqual(ok, ?histogram_record(CounterName, -2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, -2, #{})),

    %% float type accepts integers
    ?assertEqual(ok, ?histogram_record(CounterName, 5, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=f_histogram,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                [{Attributes, Buckets, Min, Max, Sum}
                 || #histogram_datapoint{bucket_counts=Buckets,
                                         attributes=Attributes,
                                         min=Min,
                                         max=Max,
                                         sum=Sum}  <- Datapoints],
            ?assertEqual([], [
                              {#{<<"c">> => <<"b">>}, [0,1,1,2,0,0,0,0,0,0,0,0,0,0,0,0], 5, 10.3, 31.1},
                              {#{}, [0,2,0,0,0,0,0,0,0,0,0,0,0,0,0,0], 1.2, 2.1, 3.3}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        5000 ->
            ct:fail(histogram_receive_timeout)
    end,


    ok.

default_view(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = z_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(z_counter, <<"counter description">>, kb, [{11, #{<<"c">> => <<"b">>}}]),

    ok.

provider_test(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),

    %% converts counter to a float value
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5.0, #{<<"c">> => <<"b">>})),

    %% ignored because only positive measurements are allowed for counters
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, -10, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{16.0, #{<<"c">> => <<"b">>}}]),
    ?assertSumReceive(view_a, <<"counter description">>, kb, [{16.0, #{<<"c">> => <<"b">>}}]),
    ?assertSumReceive(view_b, <<"counter description">>, kb, [{16.0, #{<<"c">> => <<"b">>}}]),
    ?assertSumReceive(view_c, <<"counter description">>, kb, [{16.0, #{<<"c">> => <<"b">>}}]),

    %% sum agg is default delta temporality so counter will reset
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 7, #{<<"c">> => <<"b">>})),
    otel_meter_server:force_flush(),
    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{7, #{<<"c">> => <<"b">>}}]),

    ok.

view_creation_test(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_counter:create(Meter, CounterName,
                                  #{description => CounterDesc,
                                    unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    ?assert(otel_meter_server:add_view(view_a, #{instrument_name => a_counter}, #{aggregation_module => otel_aggregation_sum})),

    {ok, View} = otel_view:new(#{instrument_name => a_counter}, #{aggregation_module => otel_aggregation_sum}),
    %% view name becomes the instrument name
    ?assertEqual(a_counter, View#view.name),

    Matches = otel_view:match_instrument_to_views(Counter, [View], false, always_off),
    ?assertMatch([_], Matches),

    {ok, ViewUnitMatch} = otel_view:new(#{instrument_name => CounterName, instrument_unit => CounterUnit}, #{aggregation_module => otel_aggregation_sum}),
    ?assertMatch([{#view{}, _}], otel_view:match_instrument_to_views(Counter, [ViewUnitMatch], false, always_off)),

    {ok, ViewUnitNotMatch} = otel_view:new(#{instrument_name => CounterName, instrument_unit => not_matching}, #{aggregation_module => otel_aggregation_sum}),
    ?assertMatch([{undefined, _}], otel_view:match_instrument_to_views(Counter, [ViewUnitNotMatch], false, always_off)),

    %% views require a unique name
    ?assert(otel_meter_server:add_view(view_b, #{instrument_name => a_counter}, #{aggregation_module => otel_aggregation_sum})),
    %% ?assertNot(otel_meter_server:add_view(view_b, #{instrument_name => a_counter}, #{aggregation_module => otel_aggregation_sum})),

    %% only one view that matches all instruments can be allowed
    ?assert(otel_meter_server:add_view(view_c, #{}, #{aggregation_module => otel_aggregation_sum})),
    %% ?assertNot(otel_meter_server:add_view(view_d, #{}, #{aggregation_module => otel_aggregation_sum})),

    ?assert(otel_meter_server:add_view(#{instrument_name => b_counter}, #{aggregation_module => otel_aggregation_sum})),
    ?assert(otel_meter_server:add_view(#{instrument_name => c_counter}, #{aggregation_module => otel_aggregation_sum})),

    ok.

wildcard_view(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),

    ViewCriteria = #{instrument_name => '*'},
    ViewConfig = #{aggregation_module => otel_aggregation_drop},

    ?assert(otel_meter_server:add_view(ViewCriteria, ViewConfig)),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_counter:create(Meter, CounterName,
                                  #{description => CounterDesc,
                                    unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 1, #{})),

    otel_meter_server:force_flush(),

    ?assertNotReceive(CounterName, CounterDesc, CounterUnit),

    {ok, View} = otel_view:new(ViewCriteria, ViewConfig),
    ?assertMatch([{#view{}, _}], otel_view:match_instrument_to_views(Counter, [View], false, always_off)),

    %% not possible to create wildcard views with a name
    {error, named_wildcard_view} = otel_view:new(view_name, ViewCriteria, ViewConfig),

    ok.

counter_add(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    _Counter = otel_counter:create(Meter, CounterName,
                                   #{description => CounterDesc,
                                     unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    ?assertMatch(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{})),
    ok.

multiple_readers(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),

    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    CounterAName = a_counter,
    _CounterA = otel_meter:create_counter(Meter, CounterAName,
                                          #{description => CounterDesc,
                                            unit => CounterUnit}),
    CounterBName = b_counter,
    _CounterB = otel_meter:create_counter(Meter, CounterBName,
                                          #{description => CounterDesc,
                                            unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    otel_meter_server:add_view(#{instrument_name => a_counter}, #{aggregation_module => otel_aggregation_sum}),
    otel_meter_server:add_view(#{instrument_name => b_counter}, #{}),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterAName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterAName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterAName, 4, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterAName, 5, #{<<"c">> => <<"b">>})),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterBName, 2, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    %% 2nd reader has counter set to drop so only 1 of b_counter is expected bc it does
    %% not set an aggregation in the view definition
    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{11, #{<<"c">> => <<"b">>}}]),
    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{11, #{<<"c">> => <<"b">>}}]),
    ?assertSumReceive(b_counter, <<"counter description">>, kb, [{2, #{<<"c">> => <<"b">>}}]),
    ?assertNotReceive(b_counter, <<"counter description">>, kb),

    ok.

explicit_histograms(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    HistogramName = a_histogram,
    HistogramDesc = <<"histogram description">>,
    HistogramUnit = ms,

    Histogram = otel_meter:create_histogram(Meter, HistogramName,
                                            #{description => HistogramDesc,
                                              unit => HistogramUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = HistogramName,
                             description = HistogramDesc,
                             kind = histogram,
                             unit = HistogramUnit}, Histogram),

    Ctx = otel_ctx:new(),

    otel_meter_server:add_view(#{instrument_name => a_histogram}, #{}),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 20, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 30, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 44, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 100, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 20000, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=a_histogram,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum}  <- Datapoints]),
            ?assertEqual([], [{#{<<"c">> => <<"b">>}, [0,0,0,1,1,0,1,0,0,0,0,0,0,0,0,1], 20, 20000, 20164},
                              {#{<<"a">> => <<"b">>, <<"d">> => <<"e">>}, [0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0], 30, 30, 30}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        5000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ok.

delta_explicit_histograms(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    HistogramName = a_histogram,
    HistogramDesc = <<"histogram description">>,
    HistogramUnit = ms,

    Ctx = otel_ctx:new(),

    Histogram = otel_meter:create_histogram(Meter, HistogramName,
                                            #{description => HistogramDesc,
                                              unit => HistogramUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = HistogramName,
                             description = HistogramDesc,
                             kind = histogram,
                             unit = HistogramUnit}, Histogram),

    otel_meter_server:add_view(#{instrument_name => a_histogram}, #{}),


    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 20, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 30, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 44, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 100, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=a_histogram,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum}  <- Datapoints]),
            ?assertEqual([], [{#{<<"c">> => <<"b">>}, [0,0,0,1,1,0,1,0,0,0,0,0,0,0,0,0], 20, 100, 164},
                              {#{<<"a">> => <<"b">>, <<"d">> => <<"e">>}, [0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0], 30, 30, 30}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        5000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 88, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=a_histogram,
                              data=#histogram{datapoints=Datapoints1}}} ->
            AttributeBuckets1 =
                [{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                              attributes=Attributes,
                                                                              min=Min,
                                                                              max=Max,
                                                                              sum=Sum}  <- Datapoints1],
            ?assertEqual([], [{#{<<"c">> => <<"b">>}, [0,0,0,0,0,0,1,0,0,0,0,0,0,0,0,0], 88, 88, 88}]                                                      -- AttributeBuckets1, AttributeBuckets1)
    after
        5000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ok.

delta_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_counter:create(Meter, CounterName,
                                  #{description => CounterDesc,
                                    unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    otel_meter_server:add_view(#{instrument_name => a_counter}, #{}),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{6, #{<<"c">> => <<"b">>}}]),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 8, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{13, #{<<"c">> => <<"b">>}}]),

    ok.

cumulative_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_counter:create(Meter, CounterName,
                                  #{description => CounterDesc,
                                    unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:new(),

    otel_meter_server:add_view(#{instrument_name => a_counter},
                               #{aggregation_module => otel_aggregation_sum}),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{6, #{<<"c">> => <<"b">>}}]),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 7, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{18, #{<<"c">> => <<"b">>}}]),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(a_counter, <<"counter description">>, kb, [{23, #{<<"c">> => <<"b">>}}]),

    ok.

kill_reader(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = z_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(z_counter, <<"counter description">>, kb, [{3, #{<<"c">> => <<"b">>}}]),

    %% counter is delta, so is reset to 0. take a measurement here before
    %% killer the reader to test that it isn't lost when the reader restarts
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),

    ReaderSup = reader_sup(),
    [ReaderPid] = [Pid || {_, Pid, _, _} <- supervisor:which_children(ReaderSup), is_pid(Pid)],
    erlang:exit(ReaderPid, kill),

    %% loop until a new reader has started
    ?UNTIL([Pid || {_, Pid, _, _} <- supervisor:which_children(ReaderSup),
                   Pid =/= ReaderPid] =/= []),

    %% This will create an ignored duplicate Counter since the Instruments table
    %% is owned by the `otel_metrics_server' process
    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    %% 13 because we don't lose previous metrics for a reader after it crashes
    ?assertSumReceive(z_counter, <<"counter description">>, kb, [{13, #{<<"c">> => <<"b">>}}]),

    ok.

kill_server(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    ACounterName = a_counter,
    CounterName = z_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    ACounter = otel_meter:create_counter(Meter, ACounterName,
                                         #{description => CounterDesc,
                                           unit => CounterUnit}),
    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, ACounterName, 2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, #{<<"a">> => <<"b">>, <<"d">> => <<"e">>})),

    CurrentPid = erlang:whereis(?GLOBAL_METER_PROVIDER_REG_NAME),
    ProviderPid = case erlang:whereis(?GLOBAL_METER_PROVIDER_REG_NAME) of
                      Pid when is_pid(Pid) -> Pid
                  end,
    erlang:exit(ProviderPid, kill),

    %% wait until process has died and born again
    ?UNTIL(erlang:whereis(?GLOBAL_METER_PROVIDER_REG_NAME) =/= CurrentPid),
    ?UNTIL(erlang:whereis(?GLOBAL_METER_PROVIDER_REG_NAME) =/= undefined),
    ?UNTIL(otel_meter_server:get_readers() =/= []),

    %% TODO: Agh! need to supervise ETS tables so meter servers can crash and not then
    %% lose all existing Instrument/View matches
    ACounter = otel_meter:create_counter(Meter, ACounterName,
                                         #{description => CounterDesc,
                                           unit => CounterUnit}),
    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{<<"c">> => <<"b">>})),

    otel_meter_server:force_flush(),

    %% at this time a crashed meter server will mean losing the recorded metrics up to that point
    ?assertSumReceive(a_counter, <<"counter description">>, kb, []),
    ?assertSumReceive(z_counter, <<"counter description">>, kb, [{9, #{<<"c">> => <<"b">>}}]),

    ok.

observable_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_counter,
    CounterDesc = <<"observable counter description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum})),

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           MeasurementAttributes1 = #{<<"a">> => <<"b">>},
                                                           MeasurementAttributes2 = #{<<"c">> => <<"d">>},
                                                           [{4, MeasurementAttributes1},
                                                            {5, MeasurementAttributes2}]
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, <<"observable counter description">>, kb, [{4, #{<<"a">> => <<"b">>}},
                                                                              {5, #{<<"c">> => <<"d">>}}]),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, <<"observable counter description">>, kb, [{4, #{<<"a">> => <<"b">>}},
                                                                              {5, #{<<"c">> => <<"d">>}}]),

    ok.

observable_updown_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_updown_counter,
    CounterDesc = <<"observable updown counter description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName}, #{aggregation_module => otel_aggregation_sum})),

    Counter = otel_meter:create_observable_updowncounter(Meter, CounterName,
                                                         fun(_) ->
                                                                 MeasurementAttributes = #{<<"a">> => <<"b">>},
                                                                 [{5, MeasurementAttributes}]
                                                         end,
                                                         [],
                                                         #{description => CounterDesc,
                                                           unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_updowncounter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, <<"observable updown counter description">>, kb, [{5, #{<<"a">> => <<"b">>}}]),

    ok.

observable_gauge(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_gauge,
    CounterDesc = <<"observable gauge description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName}, #{aggregation_module => otel_aggregation_last_value})),

    Counter = otel_meter:create_observable_gauge(Meter, CounterName,
                                                 fun(_) ->
                                                         [{5, #{<<"a">> => <<"b">>}}]
                                                 end,
                                                 [],
                                                 #{description => CounterDesc,
                                                   unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_gauge,
                             unit = CounterUnit,
                             callback=_}, Counter),

    otel_meter_server:force_flush(),

    ?assertLastValueReceive(CounterName, CounterDesc, CounterUnit, [{5, #{<<"a">> => <<"b">>}}]),

    ok.

multi_instrument_callback(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_counter,
    CounterDesc = <<"observable counter description">>,

    GaugeName = a_observable_gauge,
    GaugeDesc = <<"observable gauge description">>,

    Unit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName}, #{aggregation_module => otel_aggregation_sum})),

    Counter = otel_observable_counter:create(Meter, CounterName, #{description => CounterDesc, unit => Unit}),
    Gauge = otel_observable_gauge:create(Meter, GaugeName, #{description => GaugeDesc, unit => Unit}),

    otel_meter:register_callback(Meter, [Counter, Gauge],
                                 fun(_) ->
                                         [{CounterName, [{4, #{<<"a">> => <<"b">>}}]},
                                          {GaugeName, [{5, #{<<"a">> => <<"b">>}}]}]
                                 end, []),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, CounterDesc, Unit, [{4, #{<<"a">> => <<"b">>}}]),
    ?assertLastValueReceive(GaugeName, GaugeDesc, Unit, [{5, #{<<"a">> => <<"b">>}}]),

    ok.

multi_instrument_callback_macros(_Config) ->
    CounterName = a_observable_counter,
    CounterDesc = <<"observable counter description">>,

    GaugeName = a_observable_gauge,
    GaugeDesc = <<"observable gauge description">>,

    Unit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName}, #{aggregation_module => otel_aggregation_sum})),

    Counter = ?create_observable_counter(CounterName, #{description => CounterDesc, unit => Unit}),
    Gauge = ?create_observable_gauge(GaugeName, #{description => GaugeDesc, unit => Unit}),

    ?register_callback([Counter, Gauge],
                       fun(_) ->
                               [{CounterName, [{4, #{<<"a">> => <<"b">>}}]},
                                {GaugeName, [{5, #{<<"a">> => <<"b">>}}]}]
                       end, []),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, CounterDesc, Unit, [{4, #{<<"a">> => <<"b">>}}]),
    ?assertLastValueReceive(GaugeName, GaugeDesc, Unit, [{5, #{<<"a">> => <<"b">>}}]),

    ok.

sync_filtered_attributes(_Config) ->
    Meter = opentelemetry_experimental:get_meter(
              opentelemetry:get_application_scope(?MODULE)),

    CounterName = a_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    Counter = otel_counter:create(Meter, CounterName,
                                  #{description => CounterDesc,
                                    unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {otel_meter_default, _},
                             module = otel_meter_default,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:new(),

    ?assert(otel_meter_server:add_view(view_a, #{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum,
                                         attribute_keys => [a, b]})),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, #{a => 1, b => 2, c => 3})),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, #{a => 1, b => 2})),
    ?assertEqual(ok, ?counter_add(CounterName, 5, #{a => 1, b => 2, c => 3})),

    ?assertEqual([[[{12, #{a => 1, b => 2}}], not_exported]],
                 flush_points([{otel_metric, view_a}, {otel_metric, CounterName}], 1)),

    ok.

a_view_added_later_matches_like_a_configured_one(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    _ = otel_counter:create(Meter, a_counter, #{}),
    ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, 3, #{}),
    ?assertEqual([[[{3, #{}}]]], flush_points([{otel_metric, a_counter}], 1)),
    DefaultStream = stream_id(a_counter),
    ?assert(otel_meter_server:add_view(view_a, #{instrument_name => a_counter}, #{})),
    ?assert(otel_meter_server:add_view(view_b, #{instrument_name => another_counter}, #{})),
    ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, 5, #{}),

    ?assertEqual([[[{5, #{}}], not_exported]],
                 flush_points([{otel_metric, view_a}, {otel_metric, a_counter}], 1)),
    ?assertEqual([], [Row || Row <- ets:tab2list(metrics_otel_meter_provider_global),
                             element(1, element(2, Row)) =:= DefaultStream]),

    ok.

async_filtered_attributes(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_counter,
    CounterDesc = <<"observable counter description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum,
                                         attribute_keys => [a]})),

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           MeasurementAttributes = #{a => b,
                                                                                     c => d},
                                                           [{4, MeasurementAttributes}]
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, <<"observable counter description">>, kb, [{4, #{a => b}}]),

    ok.

delta_observable_counter(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_counter,
    CounterDesc = <<"observable counter description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName}, #{aggregation_module => otel_aggregation_sum})),

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           MeasurementAttributes = #{<<"a">> => <<"b">>},
                                                           [{4, MeasurementAttributes}]
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, <<"observable counter description">>, kb, [{4, #{<<"a">> => <<"b">>}}]),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName, <<"observable counter description">>, kb, [{0, #{<<"a">> => <<"b">>}}]),

    ok.

bad_observable_return(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_counter,
    CounterName2 = b_observable_counter,
    CounterDesc = <<"observable counter description">>,
    CounterDesc2 = <<"observable counter 2 description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName}, #{})),
    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName2}, #{})),

    _Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                    fun(_Args) ->
                                                            not_a_list
                                                    end,
                                                    [],
                                                    #{description => CounterDesc,
                                                      unit => CounterUnit}),

    _Counter2 = otel_meter:create_observable_counter(Meter, CounterName2,
                                                     fun(_Args) ->
                                                             [{not_a_number, #{}},
                                                              {7, not_a_map},
                                                              {8, #{}}]
                                                     end,
                                                     [],
                                                     #{description => CounterDesc2,
                                                       unit => CounterUnit}),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName2, <<"observable counter 2 description">>, kb, [{8, #{}}]),

    otel_meter_server:force_flush(),

    ?assertSumReceive(CounterName2, <<"observable counter 2 description">>, kb, [{8, #{}}]),

    ok.

raising_observable_callback(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),

    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter}, #{})),
    ?assert(otel_meter_server:add_view(#{instrument_name => b_observable_counter}, #{})),

    _ = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                             fun(_Args) -> error(callback_crashed) end,
                                             [],
                                             #{description => <<"raises">>, unit => kb}),
    _ = otel_meter:create_observable_counter(Meter, b_observable_counter,
                                             fun(_Args) -> [{8, #{}}] end,
                                             [],
                                             #{description => <<"observes">>, unit => kb}),

    otel_meter_server:force_flush(),
    ?assertSumReceive(b_observable_counter, <<"observes">>, kb, [{8, #{}}]),

    otel_meter_server:force_flush(),
    ?assertSumReceive(b_observable_counter, <<"observes">>, kb, [{8, #{}}]),

    ok.

raising_delta_observable_callback(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),

    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           case atomics:add_get(Calls, 1, 1) of
                                                               1 -> [{10, #{a => 1}}];
                                                               2 -> error(callback_crashed);
                                                               3 -> [{15, #{a => 1}}];
                                                               _ -> [{16, #{a => 1}}]
                                                           end
                                                   end,
                                                   [],
                                                   #{description => <<"raises once">>, unit => kb}),
    Other = atomics:new(1, []),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) ->
                                         [{a_observable_counter, [{atomics:add_get(Other, 1, 1), #{b => 1}}]}]
                                 end, []),

    ?assertEqual([[{1, #{b => 1}}, {10, #{a => 1}}],
                  [{1, #{b => 1}}],
                  [{1, #{b => 1}}, {5, #{a => 1}}],
                  [{1, #{a => 1}}, {1, #{b => 1}}]],
                 [Sums || [Sums] <- flush_sums([a_observable_counter], 4)]),

    ok.

raising_callback_merged_by_attribute_keys(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum,
                                         attribute_keys => [a]})),

    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           case atomics:add_get(Calls, 1, 1) of
                                                               1 -> [{10, #{a => 1, src => a}}];
                                                               2 -> error(callback_crashed);
                                                               3 -> [{15, #{a => 1, src => a}}];
                                                               _ -> [{16, #{a => 1, src => a}}]
                                                           end
                                                   end,
                                                   [],
                                                   #{description => <<"raises once">>, unit => kb}),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) ->
                                         [{a_observable_counter, [{100, #{a => 1, src => b}}]}]
                                 end, []),

    ?assertEqual([[{110, #{a => 1}}], [], [{5, #{a => 1}}], [{1, #{a => 1}}]],
                 [Sums || [Sums] <- flush_sums([a_observable_counter], 4)]),

    ok.

raising_callback_does_not_export_a_dropped_series(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),

    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           case atomics:add_get(Calls, 1, 1) of
                                                               1 -> [{10, #{a => 1}}];
                                                               2 -> error(callback_crashed);
                                                               3 -> [{15, #{a => 1}}];
                                                               _ -> [{16, #{a => 1}}]
                                                           end
                                                   end,
                                                   [],
                                                   #{description => <<"raises once">>, unit => kb}),
    OtherCalls = atomics:new(1, []),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) ->
                                         case atomics:add_get(OtherCalls, 1, 1) of
                                             1 -> [{a_observable_counter, [{50, #{b => 1}}]}];
                                             _ -> []
                                         end
                                 end, []),

    ?assertEqual([[{10, #{a => 1}}, {50, #{b => 1}}],
                  [],
                  [{5, #{a => 1}}],
                  [{1, #{a => 1}}]],
                 [Sums || [Sums] <- flush_sums([a_observable_counter], 4)]),

    ok.

raising_after_reader_restart(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),

    Calls = atomics:new(1, []),
    _ = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                             fun(_Args) ->
                                                     case atomics:add_get(Calls, 1, 1) of
                                                         1 -> [{10, #{}}];
                                                         2 -> [{12, #{}}];
                                                         3 -> error(callback_crashed);
                                                         _ -> [{15, #{}}]
                                                     end
                                             end,
                                             [],
                                             #{description => <<"raises after restart">>, unit => kb}),

    BeforeRestart = flush_sums([a_observable_counter], 2),

    [{_, ProviderSupPid, _, _}] = supervisor:which_children(otel_meter_provider_sup),
    {_, ReaderSup, _, _} = lists:keyfind(otel_metric_reader_sup, 1, supervisor:which_children(ProviderSupPid)),
    [ReaderPid] = [Pid || {_, Pid, _, _} <- supervisor:which_children(ReaderSup), is_pid(Pid)],
    erlang:exit(ReaderPid, kill),
    ?UNTIL([Pid || {_, Pid, _, _} <- supervisor:which_children(ReaderSup),
                   is_pid(Pid), Pid =/= ReaderPid] =/= []),

    ?assertEqual([[[{10, #{}}]], [[{2, #{}}]], [[]], [[{3, #{}}]]],
                 BeforeRestart ++ flush_sums([a_observable_counter], 2)),

    ok.

raising_callback_raises_again(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),

    Calls = atomics:new(1, []),
    _ = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                             fun(_Args) ->
                                                     case atomics:add_get(Calls, 1, 1) of
                                                         1 -> [{10, #{a => 1}}];
                                                         N when N =< 3 -> error(callback_crashed);
                                                         4 -> [{15, #{a => 1}}];
                                                         _ -> [{16, #{a => 1}}]
                                                     end
                                             end,
                                             [],
                                             #{description => <<"raises twice">>, unit => kb}),

    ?assertEqual([[{10, #{a => 1}}], [], [], [{5, #{a => 1}}], [{1, #{a => 1}}]],
                 [Sums || [Sums] <- flush_sums([a_observable_counter], 5)]),

    ok.

raising_multi_instrument_callback(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),
    ?assert(otel_meter_server:add_view(#{instrument_name => b_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),

    A = otel_meter:create_observable_counter(Meter, a_observable_counter, fun(_Args) -> [] end, [], #{}),
    B = otel_meter:create_observable_counter(Meter, b_observable_counter, fun(_Args) -> [] end, [], #{}),
    Calls = atomics:new(1, []),
    otel_meter:register_callback(Meter, [A, B],
                                 fun(_Args) ->
                                         case atomics:add_get(Calls, 1, 1) of
                                             1 -> [{a_observable_counter, [{10, #{}}]}, {b_observable_counter, [{100, #{}}]}];
                                             2 -> error(callback_crashed);
                                             _ -> [{a_observable_counter, [{15, #{}}]}, {b_observable_counter, [{150, #{}}]}]
                                         end
                                 end, []),

    ?assertEqual([[[{10, #{}}], [{100, #{}}]],
                  [[], []],
                  [[{5, #{}}], [{50, #{}}]]],
                 flush_sums([a_observable_counter, b_observable_counter], 3)),

    ok.

raising_cumulative_callback_merged_by_attribute_keys(_Config) ->
    ?assertEqual([[{110, #{a => 1}}], [], [{115, #{a => 1}}], [{116, #{a => 1}}]],
                 [Sums || [Sums] <- raise_into_merged_series(fun otel_meter:create_observable_counter/5,
                                                             [{otel_metric, a_observable}])]),
    ok.

raising_cumulative_updown_callback_merged_by_attribute_keys(_Config) ->
    ?assertEqual([[{110, #{a => 1}}], [], [{115, #{a => 1}}], [{116, #{a => 1}}]],
                 [Sums || [Sums] <- raise_into_merged_series(fun otel_meter:create_observable_updowncounter/5,
                                                             [{otel_metric, a_observable}])]),
    ok.

raising_gauge_callback_merged_by_attribute_keys(_Config) ->
    ?assertMatch([[[_]], [[]], [[_]], [[_]]],
                 raise_into_merged_series(fun otel_meter:create_observable_gauge/5,
                                          [{otel_metric, a_observable}])),
    ok.

raising_callback_with_delta_and_cumulative_readers(_Config) ->
    ?assertEqual([[[{110, #{a => 1}}], [{110, #{a => 1}}]],
                  [[], []],
                  [[{5, #{a => 1}}], [{115, #{a => 1}}]],
                  [[{1, #{a => 1}}], [{116, #{a => 1}}]]],
                 raise_into_merged_series(fun otel_meter:create_observable_counter/5,
                                          [{delta, a_observable}, {cumulative, a_observable}])),
    ok.

raising_cumulative_callback_on_the_same_series(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           case atomics:add_get(Calls, 1, 1) of
                                                               1 -> [{10, #{}}];
                                                               2 -> error(callback_crashed);
                                                               _ -> [{15, #{}}]
                                                           end
                                                   end, [], #{}),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) -> [{a_observable_counter, [{100, #{}}]}] end, []),

    ?assertEqual([[{110, #{}}], [], [{115, #{}}]],
                 [Sums || [Sums] <- flush_sums([a_observable_counter], 3)]),

    ok.

raising_callback_beside_a_sync_counter_in_another_meter(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    OtherMeter = opentelemetry_experimental:get_meter(opentelemetry:instrumentation_scope(<<"other">>, <<>>, <<>>)),
    ?assertEqual([[{3, #{s => 1}}, {10, #{o => 1}}], [{4, #{s => 1}}], [{5, #{o => 1}}, {5, #{s => 1}}]],
                 raise_beside_a_sync_counter(Meter, shared_name,
                                             fun(Callback) ->
                                                     otel_meter:create_observable_counter(OtherMeter, shared_name, Callback, [], #{})
                                             end)),
    ok.

raising_callback_renamed_onto_a_sync_counter(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(sync_counter, #{instrument_name => a_observable_counter}, #{})),
    ?assertEqual([[{3, #{s => 1}}, {10, #{o => 1}}], [{4, #{s => 1}}], [{5, #{o => 1}}, {5, #{s => 1}}]],
                 raise_beside_a_sync_counter(Meter, sync_counter,
                                             fun(Callback) ->
                                                     otel_meter:create_observable_counter(Meter, a_observable_counter, Callback, [], #{})
                                             end)),
    ok.

%% a sync counter adds 3, 4 and 5 while an observable counter exported under
%% the same name observes 10, raises, then observes 15
raise_beside_a_sync_counter(Meter, Name, CreateObservable) ->
    _ = otel_meter:create_counter(Meter, Name, #{}),
    Calls = atomics:new(1, []),
    _ = CreateObservable(fun(_Args) ->
                                 case atomics:add_get(Calls, 1, 1) of
                                     1 -> [{10, #{o => 1}}];
                                     2 -> error(callback_crashed);
                                     _ -> [{15, #{o => 1}}]
                                 end
                         end),
    [begin
         ok = otel_counter:add(otel_ctx:new(), Meter, Name, N, #{s => 1}),
         [Exported] = flush_points([{otel_metric, Name}, {otel_metric, Name}], 1),
         lists:sort(lists:append([Points || Points <- Exported, is_list(Points)]))
     end || N <- [3, 4, 5]].

two_views_with_the_same_name_keep_their_own_series(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter}, #{})),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter}, #{attribute_keys => [a]})),
    Calls = atomics:new(1, []),
    _ = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                             fun(_Args) ->
                                                     case atomics:add_get(Calls, 1, 1) of
                                                         1 -> [{10, #{a => 1, b => 1}}];
                                                         2 -> error(callback_crashed);
                                                         _ -> [{15, #{a => 1, b => 1}}]
                                                     end
                                             end, [], #{}),

    ?assertEqual([[[{10, #{a => 1}}], [{10, #{a => 1, b => 1}}]],
                  [[], []],
                  [[{5, #{a => 1}}], [{5, #{a => 1, b => 1}}]]],
                 [lists:sort(Cycle) || Cycle <- flush_points([{otel_metric, a_observable_counter},
                                                             {otel_metric, a_observable_counter}], 3)]),

    ok.

raising_callback_beside_a_wildcard_drop_view(_Config) ->
    ?assertEqual([[{110, #{}}], [], [{5, #{}}], [{1, #{}}]],
                 [Sums || [Sums] <- raise_beside_a_wildcard_drop_view()]),
    ok.

raising_cumulative_callback_beside_a_wildcard_drop_view(_Config) ->
    ?assertEqual([[{110, #{}}], [], [{115, #{}}], [{116, #{}}]],
                 [Sums || [Sums] <- raise_beside_a_wildcard_drop_view()]),
    ok.

raise_beside_a_wildcard_drop_view() ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => '*'}, #{aggregation_module => otel_aggregation_drop})),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable_counter},
                                       #{aggregation_module => otel_aggregation_sum})),
    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           case atomics:add_get(Calls, 1, 1) of
                                                               1 -> [{10, #{}}];
                                                               2 -> error(callback_crashed);
                                                               3 -> [{15, #{}}];
                                                               _ -> [{16, #{}}]
                                                           end
                                                   end, [], #{}),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) -> [{a_observable_counter, [{100, #{}}]}] end, []),
    flush_sums([a_observable_counter], 4).

sync_counter_in_a_raising_callback(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    Counter = otel_meter:create_counter(Meter, a_counter, #{}),
    otel_meter:register_callback(Meter, [Counter], fun(_Args) -> error(callback_crashed) end, []),

    ?assertEqual([[{1, #{}}], [{2, #{}}], [{3, #{}}]],
                 [begin
                      ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, N, #{}),
                      [[Sums]] = flush_sums([a_counter], 1),
                      Sums
                  end || N <- [1, 2, 3]]),

    ok.

random_raises_export_the_observed_total(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    rand:seed(exsss, {1, 2, 3}),
    Raises = list_to_tuple([rand:uniform(3) =:= 1 || _ <- lists:seq(1, 200)]),
    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           N = atomics:add_get(Calls, 1, 1),
                                                           case element(N, Raises) of
                                                               true -> error(callback_crashed);
                                                               false -> [{observed_total(N), #{a => 1}}]
                                                           end
                                                   end, [], #{}),
    Other = atomics:new(1, []),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) -> [{a_observable_counter, [{atomics:add_get(Other, 1, 3), #{b => 1}}]}] end, []),

    Exported = lists:append([Sums || [Sums] <- flush_sums([a_observable_counter], 200), is_list(Sums)]),
    LastObserved = lists:last([N || N <- lists:seq(1, 200), not element(N, Raises)]),
    ?assertEqual({observed_total(LastObserved), 3 * LastObserved},
                 {lists:sum([V || {V, #{a := 1}} <- Exported]), lists:sum([V || {V, #{b := 1}} <- Exported])}),
    ?assertEqual([], [P || P = {V, _} <- Exported, V < 0]),

    ok.

observed_total(N) ->
    lists:sum([I rem 5 + 1 || I <- lists:seq(1, N)]).

%% A reports 10, raises, then 15 and 16, while B reports 100 into the
%% same series once a view keeps only attribute `a'. Each reader runs the
%% callbacks, so A's step is set per collection rather than per call.
raise_into_merged_series(Create, Series) ->
    Meter = opentelemetry_experimental:get_meter(),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable},
                                       #{attribute_keys => [a]})),
    Step = atomics:new(1, []),
    Instrument = Create(Meter, a_observable,
                        fun(_Args) ->
                                case atomics:get(Step, 1) of
                                    1 -> [{10, #{a => 1, src => a}}];
                                    2 -> error(callback_crashed);
                                    3 -> [{15, #{a => 1, src => a}}];
                                    4 -> [{16, #{a => 1, src => a}}]
                                end
                        end, [], #{}),
    otel_meter:register_callback(Meter, [Instrument],
                                 fun(_Args) -> [{a_observable, [{100, #{a => 1, src => b}}]}] end, []),
    lists:append([begin
                      atomics:put(Step, 1, N),
                      flush_points(Series, 1)
                  end || N <- lists:seq(1, 4)]).

flush_sums(Names, Count) ->
    flush_points([{otel_metric, Name} || Name <- Names], Count).

%% force_flush returns once every reader has exported, so a metric not in the
%% mailbox by then was not exported
flush_points(Series, Count) ->
    [begin
         otel_meter_server:force_flush(),
         [receive
              {Tag, #metric{name=Name, data=Data}} ->
                  lists:sort(points(Data))
          after 0 ->
                  not_exported
          end || {Tag, Name} <- Series]
     end || _ <- lists:seq(1, Count)].

points(#sum{datapoints=Datapoints}) ->
    [{V, Attributes} || #datapoint{value=V, attributes=Attributes} <- Datapoints];
points(#gauge{datapoints=Datapoints}) ->
    [{V, Attributes} || #datapoint{value=V, attributes=Attributes} <- Datapoints];
points(#histogram{datapoints=Datapoints}) ->
    [{Sum, Attributes} || #histogram_datapoint{sum=Sum, attributes=Attributes} <- Datapoints].

a_view_added_later_keeps_unexported_delta_increments(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    _ = otel_counter:create(Meter, a_counter, #{}),
    ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, 5, #{}),
    DefaultStream = stream_id(a_counter),
    ?assert(otel_meter_server:add_view(view_a, #{instrument_name => a_counter}, #{attribute_keys => []})),

    ?assertEqual([[[{5, #{}}], []], [not_exported, []]],
                 flush_points([{otel_metric, a_counter}, {otel_metric, view_a}], 2)),
    ?assertEqual([], stream_rows(DefaultStream)),

    ok.

a_view_added_later_keeps_the_cumulative_total(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    _ = otel_counter:create(Meter, a_counter, #{}),
    Add = fun(N) -> ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, N, #{}) end,
    Add(5),
    ?assertEqual([[[{5, #{}}]]], flush_points([{otel_metric, a_counter}], 1)),
    Add(2),
    ?assert(otel_meter_server:add_view(#{instrument_name => a_counter}, #{})),
    Add(1),

    ?assertEqual([[[{1, #{}}], [{7, #{}}]], [not_exported, [{1, #{}}]]],
                 [lists:sort(Cycle) || Cycle <- flush_points([{otel_metric, a_counter}, {otel_metric, a_counter}], 2)]),

    ok.

a_retired_stream_leaves_no_exemplars(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    _ = otel_counter:create(Meter, a_counter, #{}),
    ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, 5, #{a => 1}),
    [#stream{id=Id, reader=ReaderId, exemplar_reservoir=Reservoir}] =
        [S || {_, S=#stream{name=a_counter}} <- ets:tab2list(streams_otel_meter_provider_global)],
    ?assert(otel_meter_server:add_view(view_a, #{instrument_name => a_counter}, #{})),
    %% a measurement that read the stream before the view lands in the generation after the next collect
    LateSeries = {Id, term_to_binary(#{}), ReaderId, otel_metric_reader:checkpoint_generation(ReaderId) + 1},
    _ = otel_metric_exemplar_reservoir:offer(otel_ctx:new(), Reservoir, exemplars_otel_meter_provider_global,
                                             LateSeries, 1, #{a => 1}),

    ?assertMatch([[[{5, #{}}], _]], flush_points([{otel_metric, a_counter}, {otel_metric, view_a}], 1)),
    ?assertEqual([], [Row || Row <- ets:tab2list(exemplars_otel_meter_provider_global),
                             element(1, exemplar_series(Row)) =:= Id]),

    ok.

raising_callback_keeps_a_monotonic_delta_non_negative(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    Calls = atomics:new(1, []),
    Counter = otel_meter:create_observable_counter(Meter, a_observable_counter,
                                                   fun(_Args) ->
                                                           case atomics:add_get(Calls, 1, 1) of
                                                               1 -> [{1, #{a => 1}}];
                                                               2 -> error(callback_crashed);
                                                               _ -> [{3, #{a => 1}}]
                                                           end
                                                   end, [], #{}),
    Other = atomics:new(1, []),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_Args) ->
                                         case atomics:add_get(Other, 1, 1) of
                                             1 -> [{a_observable_counter, [{50, #{b => 1}}]}];
                                             2 -> [];
                                             _ -> [{a_observable_counter, [{2, #{b => 1}}]}]
                                         end
                                 end, []),

    ?assertEqual([[{1, #{a => 1}}, {50, #{b => 1}}], [], [{2, #{a => 1}}, {2, #{b => 1}}]],
                 [Sums || [Sums] <- flush_sums([a_observable_counter], 3)]),

    ok.

raising_gauge_callback_keeps_a_healthy_callbacks_series(_Config) ->
    ?assertEqual([[{1, #{a => 1}}, {7, #{b => 1}}], [{14, #{b => 1}}], [{1, #{a => 1}}, {21, #{b => 1}}]],
                 raise_beside_a_healthy_callback()),
    ok.

raising_histogram_callback_keeps_a_healthy_callbacks_series(_Config) ->
    ?assert(otel_meter_server:add_view(#{instrument_name => a_observable},
                                       #{aggregation_module => otel_aggregation_histogram_explicit})),
    ?assertEqual([[{1, #{a => 1}}, {7, #{b => 1}}], [{14, #{b => 1}}], [{1, #{a => 1}}, {21, #{b => 1}}]],
                 raise_beside_a_healthy_callback()),
    ok.

%% the gauge's own callback reports `a' and raises on the second collection,
%% while another callback reports `b' as 7, 14 and 21
raise_beside_a_healthy_callback() ->
    Meter = opentelemetry_experimental:get_meter(),
    Calls = atomics:new(1, []),
    Gauge = otel_meter:create_observable_gauge(Meter, a_observable,
                                               fun(_Args) ->
                                                       case atomics:add_get(Calls, 1, 1) of
                                                           2 -> error(callback_crashed);
                                                           _ -> [{1, #{a => 1}}]
                                                       end
                                               end, [], #{}),
    Healthy = atomics:new(1, []),
    otel_meter:register_callback(Meter, [Gauge],
                                 fun(_Args) -> [{a_observable, [{7 * atomics:add_get(Healthy, 1, 1), #{b => 1}}]}] end, []),
    [Points || [Points] <- flush_points([{otel_metric, a_observable}], 3)].

raising_callback_leaves_no_exemplars(_Config) ->
    _ = raise_into_merged_series(fun otel_meter:create_observable_counter/5, [{otel_metric, a_observable}]),
    ?assertEqual([], [Series || Row <- ets:tab2list(exemplars_otel_meter_provider_global),
                                Series <- [exemplar_series(Row)],
                                not ets:member(metrics_otel_meter_provider_global, Series)]),
    ok.

restarting_the_reader_supervisor_keeps_each_readers_rows(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    _ = otel_counter:create(Meter, a_counter, #{}),
    ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, 3, #{}),
    ReaderSup = reader_sup(),
    erlang:exit(ReaderSup, kill),
    ?UNTIL(begin
               NewReaderSup = reader_sup(),
               NewReaderSup =/= ReaderSup andalso
                   [Pid || {_, Pid, _, _} <- supervisor:which_children(NewReaderSup), is_pid(Pid)] =/= []
           end),
    ok = otel_counter:add(otel_ctx:new(), Meter, a_counter, 4, #{}),

    ?assertEqual([[[{7, #{}}]]], flush_points([{otel_metric, a_counter}], 1)),
    Streams = ets:tab2list(streams_otel_meter_provider_global),
    ?assertMatch([_], Streams),
    ReaderIds = [ReaderId || {_, #stream{reader=ReaderId}} <- Streams],
    ?assertEqual([], [Row || Row <- ets:tab2list(metrics_otel_meter_provider_global),
                             not lists:member(element(3, element(2, Row)), ReaderIds)]),

    ok.

%% Collecting four times the streams costs four times the work when each
%% stream's collect reads only its own rows, and sixteen times when it scans
%% every stream's rows. The bound is the geometric mean of the two. Work is
%% the reader's reductions, which ETS charges per object a select examines and
%% which, unlike wall time, a loaded machine doesn't change.
collect_grows_linearly_with_streams(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    [ReaderPid] = [Pid || {_, Pid, _, _} <- supervisor:which_children(reader_sup()), is_pid(Pid)],
    add_counters(Meter, 1, 250),
    Small = collect_reductions(ReaderPid, 250),
    add_counters(Meter, 251, 1000),
    Large = collect_reductions(ReaderPid, 1000),
    ?assert(Large < 8 * Small, {Small, Large}),
    ok.

%% As above, with an exemplar on every series: collecting a datapoint's
%% exemplars reads only that series' exemplars, not every series'.
exemplar_collect_grows_linearly_with_streams(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    [ReaderPid] = [Pid || {_, Pid, _, _} <- supervisor:which_children(reader_sup()), is_pid(Pid)],
    add_counters(Meter, 1, 250),
    Small = collect_reductions(ReaderPid, 250),
    add_counters(Meter, 251, 1000),
    record_counters(Meter, 1, 250),
    Large = collect_reductions(ReaderPid, 1000),
    ?assert(Large < 8 * Small, {Small, Large}),
    ok.

%% Each counter's default stream is retired by its own collect, so the walk
%% that collects it may come across it again as retiring. Whether it does
%% depends on where the retiring entry hashes, which is why there are many.
a_stream_retired_during_a_collection_is_exported_once_more(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    Names = [list_to_atom("counter_" ++ integer_to_list(N)) || N <- lists:seq(1, 32)],
    [begin
         _ = otel_counter:create(Meter, Name, #{}),
         ok = otel_counter:add(otel_ctx:new(), Meter, Name, 1, #{})
     end || Name <- Names],
    Exported = fun() ->
                       ok = otel_meter_server:force_flush(),
                       Received = received_metric_names(),
                       [length([N || N <- Received, N =:= Name]) || Name <- Names]
               end,
    Once = [1 || _ <- Names],
    Never = [0 || _ <- Names],
    ?assertEqual([Once, Once, Never], [Exported() || _ <- lists:seq(1, 3)]),
    ok.

received_metric_names() ->
    receive
        {otel_metric, #metric{name=Name}} -> [Name | received_metric_names()]
    after
        0 -> []
    end.

add_counters(Meter, From, To) ->
    [_ = otel_counter:create(Meter, counter_name(N), #{}) || N <- lists:seq(From, To)],
    record_counters(Meter, From, To).

record_counters(Meter, From, To) ->
    [ok = otel_counter:add(otel_ctx:new(), Meter, counter_name(N), 1, #{attribute => A})
     || N <- lists:seq(From, To), A <- lists:seq(1, 8)],
    ok.

counter_name(N) ->
    list_to_atom("counter_" ++ integer_to_list(N)).

collect_reductions(ReaderPid, Streams) ->
    {reductions, Before} = erlang:process_info(ReaderPid, reductions),
    ok = otel_metric_reader:call_collect(ReaderPid),
    {reductions, After} = erlang:process_info(ReaderPid, reductions),
    Streams = count_received_metrics(),
    After - Before.

count_received_metrics() ->
    receive
        {otel_metric, #metric{}} -> 1 + count_received_metrics()
    after
        0 -> 0
    end.

stream_rows(StreamId) ->
    [Row || Row <- ets:tab2list(metrics_otel_meter_provider_global), element(1, element(2, Row)) =:= StreamId].

exemplar_series(Row) ->
    case element(1, Row) of
        {Series, _Bucket} -> Series;
        Series -> Series
    end.

advisory_params(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    % explicit_bucket_boundaries allowed only for histograms
    Counter = otel_counter:create(Meter, invalid_1,
                                  #{advisory_params => #{explicit_bucket_boundaries => [1, 2, 3]}}),
    ?assertEqual(Counter#instrument.advisory_params, #{}),

    % advisory parameters different from explicit_bucket_boundaries are not allowed
    Counter1 = otel_counter:create(Meter, invalid_2,
                                   #{advisory_params => #{invalid => invalid}}),
    ?assertEqual(Counter1#instrument.advisory_params, #{}),

    % explicit_bucket_boundaries should be an ordered list of numbers
    Histo1 = otel_histogram:create(
               Meter, invalid_3,
               #{advisory_params => #{explicit_bucket_boundaries => invalid}}),
    ?assertEqual(Histo1#instrument.advisory_params, #{}),

    Histo2 = otel_histogram:create(Meter, invalid_4,
                                  #{advisory_params => #{explicit_bucket_boundaries => [2,1,4]}}),
    ?assertEqual(Histo2#instrument.advisory_params, #{}),

    % when valid use the explicit_bucket_boundaries from advisory_params if not set in a view
    Histogram = otel_histogram:create(Meter, a_histogram,
                                  #{advisory_params => #{explicit_bucket_boundaries => [10, 20, 30]}}),
    ?assertEqual(Histogram#instrument.advisory_params, #{explicit_bucket_boundaries => [10, 20, 30]}),

    %% an empty boundaries list can be used to get a single bucket histogram `(-Inf, +Inf)'
    BHistogram = otel_histogram:create(Meter, b_histogram,
                                       #{advisory_params => #{explicit_bucket_boundaries => []}}),
    ?assertEqual(BHistogram#instrument.advisory_params, #{explicit_bucket_boundaries => []}),

    Ctx = otel_ctx:new(),
    HistogramName = a_histogram,
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 15, #{<<"a">> => <<"1">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 50, #{<<"a">> => <<"1">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 26, #{<<"a">> => <<"2">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=a_histogram,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints]),
            ?assertEqual([], [{#{<<"a">> => <<"1">>}, [0,1,0,1], 15, 50, 65},
                              {#{<<"a">> => <<"2">>}, [0,0,1,0], 26, 26, 26}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        5000 ->
            ct:fail(histogram_receive_timeout)
    end,

    % explicit_bucket_boundaries from view have precedence
    ?assert(otel_meter_server:add_view(view, #{instrument_name => b_histogram}, #{
        aggregation_module => otel_aggregation_histogram_explicit,
        aggregation_options => #{explicit_bucket_boundaries => [10, 100]}})),

    HistogramBName = b_histogram,
    HistogramB = otel_histogram:create(Meter, HistogramBName,
                                  #{advisory_params => #{explicit_bucket_boundaries => [10, 20, 30]}}),
    ?assertEqual(HistogramB#instrument.advisory_params, #{explicit_bucket_boundaries => [10, 20, 30]}),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramBName, 15, #{<<"a">> => <<"1">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramBName, 50, #{<<"a">> => <<"1">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramBName, 26, #{<<"a">> => <<"2">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=view,
                              data=#histogram{datapoints=DatapointsB}}} ->
            AttributeBucketsB =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- DatapointsB]),
            ?assertEqual([], [{#{<<"a">> => <<"1">>}, [0,2,0], 15, 50, 65},
                              {#{<<"a">> => <<"2">>}, [0,1,0], 26, 26, 26}]
                         -- AttributeBucketsB, AttributeBucketsB)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end.

histogram_aggregation_options(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    ?assert(otel_meter_server:add_view(view, #{instrument_name => histogram}, #{
        aggregation_module => otel_aggregation_histogram_explicit,
        aggregation_options => #{explicit_bucket_boundaries => [10, 100]}})),

    HistogramName = histogram,
    _Histogram = otel_histogram:create(Meter, HistogramName, #{}),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 15, #{<<"a">> => <<"1">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 50, #{<<"a">> => <<"1">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HistogramName, 26, #{<<"a">> => <<"2">>})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=view,
                              data=#histogram{datapoints=DatapointsB}}} ->
            AttributeBucketsB =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- DatapointsB]),
            ?assertEqual([], [{#{<<"a">> => <<"1">>}, [0,2,0], 15, 50, 65},
                              {#{<<"a">> => <<"2">>}, [0,1,0], 26, 26, 26}]
                         -- AttributeBucketsB, AttributeBucketsB)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end.

sync_delta_histogram(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),
    HttpReqHistogramName = http_requests,
    ?assert(otel_meter_server:add_view(http_req_view, #{instrument_name => http_requests}, #{
                                                         aggregation_module => otel_aggregation_histogram_explicit,
                                                         aggregation_options => #{explicit_bucket_boundaries => []}})),

    _HttpReqHistogram = otel_histogram:create(Meter, http_requests, #{}),

    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 50, #{verb => <<"GET">>,
                                                                                   status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 100, #{verb => <<"GET">>,
                                                                                    status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 1, #{verb => <<"GET">>,
                                                                                  status => 500})),


    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[2],50,100,150},
                              {#{status => 500,verb => <<"GET">>},[1],1,1,1}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    otel_meter_server:force_flush(),

    %% TODO: check for nothing

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=[]}}} ->
            ok
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 5, #{verb => <<"GET">>,
                                                                                  status => 500})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 2, #{verb => <<"GET">>,
                                                                                  status => 500})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints1}}} ->
            AttributeBuckets1 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints1]),
            ?assertEqual([], [{#{status => 500,verb => <<"GET">>},[2],2,5,7}]
                         -- AttributeBuckets1, AttributeBuckets1)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 100, #{verb => <<"GET">>,
                                                                                    status => 200})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints2}}} ->
            AttributeBuckets2 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints2]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[1],100,100,100}]
                         -- AttributeBuckets2, AttributeBuckets2)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 200, #{verb => <<"GET">>,
                                                                                    status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 30, #{verb => <<"GET">>,
                                                                                   status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 50, #{verb => <<"GET">>,
                                                                                   status => 200})),
    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints3}}} ->
            AttributeBuckets3 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints3]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[3],30,200,280}]
                         -- AttributeBuckets3, AttributeBuckets3)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,
    ok.

sync_cumulative_histogram(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    ?assert(otel_meter_server:add_view(http_req_view, #{instrument_name => http_requests}, #{
                                                         aggregation_module => otel_aggregation_histogram_explicit,
                                                         aggregation_options => #{explicit_bucket_boundaries => []}})),

    Ctx = otel_ctx:new(),
    HttpReqHistogramName = http_requests,
    _HttpReqHistogram = otel_histogram:create(Meter, HttpReqHistogramName, #{}),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 50, #{verb => <<"GET">>,
                                                                                   status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 100, #{verb => <<"GET">>,
                                                                                    status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 1, #{verb => <<"GET">>,
                                                                                  status => 500})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[2],50,100,150},
                              {#{status => 500,verb => <<"GET">>},[1],1,1,1}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints0}}} ->
            AttributeBuckets0 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints0]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[2],50,100,150},
                              {#{status => 500,verb => <<"GET">>},[1],1,1,1}]
                         -- AttributeBuckets0, AttributeBuckets0)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 5, #{verb => <<"GET">>,
                                                                                  status => 500})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 2, #{verb => <<"GET">>,
                                                                                  status => 500})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints1}}} ->
            AttributeBuckets1 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints1]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[2],50,100,150},
                              {#{status => 500,verb => <<"GET">>},[3],1,5,8}]
                         -- AttributeBuckets1, AttributeBuckets1)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 100, #{verb => <<"GET">>,
                                                                                    status => 200})),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints2}}} ->
            AttributeBuckets2 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints2]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[3],50,100,250},
                              {#{status => 500,verb => <<"GET">>},[3],1,5,8}]
                         -- AttributeBuckets2, AttributeBuckets2)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 100, #{verb => <<"GET">>,
                                                                                    status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 30, #{verb => <<"GET">>,
                                                                                   status => 200})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, HttpReqHistogramName, 50, #{verb => <<"GET">>,
                                                                                   status => 200})),
    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=http_req_view,
                              data=#histogram{datapoints=Datapoints3}}} ->
            AttributeBuckets3 =
                lists:sort([{Attributes, Buckets, Min, Max, Sum} || #histogram_datapoint{bucket_counts=Buckets,
                                                                                         attributes=Attributes,
                                                                                         min=Min,
                                                                                         max=Max,
                                                                                         sum=Sum} <- Datapoints3]),
            ?assertEqual([], [{#{status => 200,verb => <<"GET">>},[6],30,100,430},
                              {#{status => 500,verb => <<"GET">>},[3],1,5,8}]
                         -- AttributeBuckets3, AttributeBuckets3)
    after
        1000 ->
            ct:fail(histogram_receive_timeout)
    end,
    ok.

async_cumulative_page_faults(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = page_faults,
    CounterDesc = <<"number of page faults">>,
    CounterUnit = '1',

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum})),

    %% use an atomic to change the returned value of the observable callback on each call
    IntervalCounter = atomics:new(1, []),
    Pid1001 = #{pid => 1001},
    Pid1002 = #{pid => 1002},
    Pid1003 = #{pid => 1003},

    %% tuple of the measurements to return from the observable callback for each time interval
    %% and the corresponding expected metrics to get from the exporter.
    MeasurementsAndExpected = {{[{50, Pid1001}, {30, Pid1002}],
                                [{50, Pid1001}, {30, Pid1002}]},
                               {[{53, Pid1001}, {38, Pid1002}],
                                [{53, Pid1001}, {38, Pid1002}]},
                               {[{56, Pid1001}, {42, Pid1002}],
                                [{56, Pid1001}, {42, Pid1002}]},
                               {[{60, Pid1001}, {47, Pid1002}],
                                [{60, Pid1001}, {47, Pid1002}]},
                               {[{53, Pid1002}, {5, Pid1003}],
                                [{53, Pid1002}, {5, Pid1003}]},
                               {[{10, Pid1001}, {57, Pid1002}, {8, Pid1003}],
                                [{10, Pid1001}, {57, Pid1002}, {8, Pid1003}]}},

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           Interval = atomics:add_get(IntervalCounter, 1, 1),
                                                           element(1, element(Interval, MeasurementsAndExpected))
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    lists:foreach(fun({_, Expected}) ->
                        otel_meter_server:force_flush(),

                        %% verify the delta metrics
                        check_observer_results(CounterName, Expected)
                end, tuple_to_list(MeasurementsAndExpected)),

    ok.

async_delta_page_faults(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = page_faults,
    CounterDesc = <<"number of page faults">>,
    CounterUnit = '1',

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum})),

    %% use an atomic to change the returned value of the observable callback on each call
    IntervalCounter = atomics:new(1, []),
    Pid1001 = #{pid => 1001},
    Pid1002 = #{pid => 1002},
    Pid1003 = #{pid => 1003},

    %% tuple of the measurements to return from the observable callback for each time interval
    %% and the corresponding expected metrics to get from the exporter.
    MeasurementsAndExpected = {{[{50, Pid1001}, {30, Pid1002}],
                                [{50, Pid1001}, {30, Pid1002}]},
                               {[{53, Pid1001}, {38, Pid1002}],
                                [{3, Pid1001}, {8, Pid1002}]},
                               {[{56, Pid1001}, {42, Pid1002}],
                                [{3, Pid1001}, {4, Pid1002}]},
                               {[{60, Pid1001}, {47, Pid1002}],
                                [{4, Pid1001}, {5, Pid1002}]},
                               {[{53, Pid1002}, {5, Pid1003}],
                                [{6, Pid1002}, {5, Pid1003}]},
                               {[{10, Pid1001}, {57, Pid1002}, {8, Pid1003}],
                                [{10, Pid1001}, {4, Pid1002}, {3, Pid1003}]}},

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           Interval = atomics:add_get(IntervalCounter, 1, 1),
                                                           element(1, element(Interval, MeasurementsAndExpected))
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    lists:foldl(fun({_, Expected}, {LastPid1001StartTime, LastPid1002StartTime}) ->
                        otel_meter_server:force_flush(),

                        %% verify the delta metrics
                        Results = check_observer_results(CounterName, Expected),

                        %% check that the start times change on each collection
                        Pid1001StartTime1 =
                            case lists:keyfind(#{pid => 1001}, 2, Results) of
                                false ->
                                    false;
                                {_, _, Pid1001StartTime, _} ->
                                    ?assertNotEqual(Pid1001StartTime, LastPid1001StartTime),
                                    Pid1001StartTime
                            end,

                        Pid1002StartTime1 =
                            case lists:keyfind(#{pid => 1001}, 2, Results) of
                                false ->
                                    false;
                                {_, _, Pid1002StartTime, _} ->
                                    ?assertNotEqual(Pid1002StartTime, LastPid1002StartTime),
                                    Pid1002StartTime
                            end,

                        {Pid1001StartTime1, Pid1002StartTime1}
                end, {0, 0}, tuple_to_list(MeasurementsAndExpected)),

    ok.

async_attribute_removal(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = page_faults,
    CounterDesc = <<"number of page faults">>,
    CounterUnit = '1',

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum,
                                         attribute_keys => []})),

    %% use an atomic to change the returned value of the observable callback on each call
    IntervalCounter = atomics:new(1, []),
    Pid1001 = #{pid => 1001},
    Pid1002 = #{pid => 1002},
    Pid1003 = #{pid => 1003},

    %% tuple of the measurements to return from the observable callback for each time interval
    %% and the corresponding expected metrics to get from the exporter.
    MeasurementsAndExpected = {{[{50, Pid1001}, {30, Pid1002}],
                                [{80, #{}}]},
                               {[{53, Pid1001}, {38, Pid1002}],
                                [{91, #{}}]},
                               {[{56, Pid1001}, {42, Pid1002}],
                                [{98, #{}}]},
                               {[{60, Pid1001}, {47, Pid1002}],
                                [{107, #{}}]},
                               {[{53, Pid1002}, {5, Pid1003}],
                                [{58, #{}}]},
                               {[{10, Pid1001}, {57, Pid1002}, {8, Pid1003}],
                                [{75, #{}}]}},

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           Interval = atomics:add_get(IntervalCounter, 1, 1),
                                                           element(1, element(Interval, MeasurementsAndExpected))
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    lists:foreach(fun({_, Expected}) ->
                          otel_meter_server:force_flush(),
                          check_observer_results(CounterName, Expected)
                  end, tuple_to_list(MeasurementsAndExpected)),

    ok.


simple_fixed_exemplars(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = test_exemplar_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    CBAttributes = #{<<"c">> => <<"b">>},
    CBFGAttributes = #{<<"c">> => <<"b">>, <<"f">> => <<"g">>},
    FGAttributes = #{<<"f">> => <<"g">>},
    ABDEAttributes = #{<<"a">> => <<"b">>, <<"d">> => <<"e">>},

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum,
                                         attribute_keys => [<<"c">>]})),

    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:get_current(),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, CBFGAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, ABDEAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, CBFGAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, CBFGAttributes)),

    ExemplarsTab = exemplars_otel_meter_provider_global,

    [Reader] = otel_meter_server:get_readers(),
    ReaderId = element(2, Reader),

    %% default number of exemplars in SimpleFixedReservoir is the number of schedulers
    MaxExemplars = erlang:system_info(schedulers_online),

    %% measurements recorded before the first collection so generation is `0'
    Generation0 = 0,
    ExemplarReservoir = otel_metric_exemplar_reservoir:new(otel_metric_exemplar_reservoir_simple, #{}, fun otel_metric_exemplar_filter:always_on/6),
    %% exemplars for CBAttributes should be the min of 3
    %% (the number of measurements we made above) and MaxExemplars
    CBAttributesBinary = term_to_binary(CBAttributes),
    [[Count]] = ets:match(ExemplarsTab, {{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '$1'}),
    ?assertEqual(3, Count),
    Matches = otel_metric_exemplar_reservoir:collect(ExemplarReservoir, ExemplarsTab, {stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}),
    %% collection deletes the objects
    ?assertEqual([], ets:match(ExemplarsTab, {{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '$1'})),
    ?assertEqual([], ets:match(ExemplarsTab, {{{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '_'}, '$1'})),
    ?assertEqual(min(3, MaxExemplars), length(Matches)),

    %% bump generation
    otel_meter_server:force_flush(),

    %% now do more than `MaxExemplars' measurements to check it still only keeps
    %% total of `MaxExemplars'
    TotalMeasurements = MaxExemplars + 20,
    lists:foreach(fun(N) ->
                          ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, N, CBFGAttributes))
                  end, lists:seq(1, TotalMeasurements)),

    %% total number of exemplars for `CBAttributes' should be `MaxExemplars'
    %% (the number of measurements we made above) and `MaxExemplars'
    Generation1 = 1,

    [[Count1]] = ets:match(ExemplarsTab, {{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation1}, '$1'}),
    Matches1 = otel_metric_exemplar_reservoir:collect(ExemplarReservoir, ExemplarsTab, {stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation1}),

    %% check that attributes on exemplars are FGAttributes
    ?assertMatch(FGAttributes, (hd(Matches1))#exemplar.filtered_attributes),

    %% collection deletes the objects
    ?assertEqual([], ets:match(ExemplarsTab, {{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '$1'})),
    ?assertEqual([], ets:match(ExemplarsTab, {{{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '_'}, '$1'})),

    ?assertEqual(TotalMeasurements, Count1),
    ?assertEqual(MaxExemplars, length(Matches1)),

    otel_meter_server:force_flush(),

    ?assertSumReceive(test_exemplar_counter, <<"counter description">>, kb, [{11, #{<<"c">> => <<"b">>} }]),

    ok.

float_simple_fixed_exemplars(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = test_exemplar_float_counter,
    CounterDesc = <<"float counter description">>,
    CounterUnit = kb,

    CBAttributes = #{<<"c">> => <<"b">>},
    ABDEAttributes = #{<<"a">> => <<"b">>, <<"d">> => <<"e">>},

    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:get_current(),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2.2, CBAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3.3, ABDEAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4.1, CBAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5.8, CBAttributes)),

    ExemplarsTab = exemplars_otel_meter_provider_global,

    [Reader] = otel_meter_server:get_readers(),
    ReaderId = element(2, Reader),

    %% default number of exemplars in SimpleFixedReservoir is the number of schedulers
    MaxExemplars = erlang:system_info(schedulers_online),

    [Reader] = otel_meter_server:get_readers(),
    ReaderId = element(2, Reader),

    %% measurements recorded before the first collection so generation is `0'
    Generation0 = 0,
    ExemplarReservoir = otel_metric_exemplar_reservoir:new(otel_metric_exemplar_reservoir_simple, #{}, fun otel_metric_exemplar_filter:always_on/6),
    %% exemplars for CBAttributes should be the min of 3
    %% (the number of measurements we made above) and MaxExemplars
    CBAttributesBinary = term_to_binary(CBAttributes),
    [[Count]] = ets:match(ExemplarsTab, {{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}, '$1'}),
    ?assertEqual(3, Count),
    Matches = otel_metric_exemplar_reservoir:collect(ExemplarReservoir, ExemplarsTab, {stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}),
    %% collection deletes the objects
    ?assertEqual([], ets:match(ExemplarsTab, {{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}, '$1'})),
    ?assertEqual([], ets:match(ExemplarsTab, {{{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}, '_'}, '$1'})),
    ?assertEqual(min(3, MaxExemplars), length(Matches)),

    otel_meter_server:force_flush(),
    ?assertSumReceive(CounterName, CounterDesc, CounterUnit, [{12.1, CBAttributes}]),

    %% now do more than `MaxExemplars' measurements to check it still only keeps
    %% total of `MaxExemplars'
    TotalMeasurements = MaxExemplars + 20,
    lists:foreach(fun(N) ->
                          ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, N, CBAttributes))
                  end, lists:seq(1, TotalMeasurements)),

    %% total number of exemplars for `CBAttributes' should be `MaxExemplars'
    %% (the number of measurements we made above) and `MaxExemplars'
    Generation1 = 1,
    [[Count1]] = ets:match(ExemplarsTab, {{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation1}, '$1'}),
    Matches1 = otel_metric_exemplar_reservoir:collect(ExemplarReservoir, ExemplarsTab, {stream_id(CounterName), CBAttributesBinary, ReaderId, Generation1}),

    %% collection deletes the objects
    ?assertEqual([], ets:match(ExemplarsTab, {{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}, '$1'})),
    ?assertEqual([], ets:match(ExemplarsTab, {{{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}, '_'}, '$1'})),

    ?assertEqual(TotalMeasurements, Count1),
    ?assertEqual(MaxExemplars, length(Matches1)),

    ok.

explicit_histogram_exemplars(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = f_histogram,
    CounterDesc = <<"macro made histogram description">>,
    CounterUnit = kb,
    CBAttributes = #{<<"c">> => <<"b">>},

    _Counter = ?create_histogram(CounterName, #{description => CounterDesc,
                                                unit => CounterUnit}),
    Ctx = otel_ctx:new(),

    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, 10.3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, 10.3, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, ?histogram_record(CounterName, 5.5, #{<<"c">> => <<"b">>})),

    %% without attributes
    ?assertEqual(ok, ?histogram_record(CounterName, 1.2, #{})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, 2.1, #{})),

    %% negative values are discarded
    ?assertEqual(ok, ?histogram_record(CounterName, -2, #{<<"c">> => <<"b">>})),
    ?assertEqual(ok, otel_histogram:record(Ctx, Meter, CounterName, -2, #{})),

    %% float type accepts integers
    ?assertEqual(ok, ?histogram_record(CounterName, 5, #{<<"c">> => <<"b">>})),

    ExemplarsTab = exemplars_otel_meter_provider_global,

    [Reader] = otel_meter_server:get_readers(),
    ReaderId = element(2, Reader),

    %% measurements recorded before the first collection so generation is `0'
    Generation0 = 0,
    ExemplarReservoir = otel_metric_exemplar_reservoir:new(otel_metric_exemplar_reservoir_aligned_histogram, #{}, fun otel_metric_exemplar_filter:always_on/6),

    CBAttributesBinary = term_to_binary(CBAttributes),
    Matches = otel_metric_exemplar_reservoir:collect(ExemplarReservoir, ExemplarsTab, {stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}),
    ?assertEqual([], ets:match(ExemplarsTab, {{{stream_id(CounterName), CBAttributesBinary, ReaderId, Generation0}, '_'}, '$1'})),
    ?assertMatch([{exemplar,5, _, _ , _, _},
                  {exemplar,5.5, _, _ , _, _},
                  {exemplar,10.3, _, _ , _, _}], lists:sort(Matches)),

    otel_meter_server:force_flush(),

    receive
        {otel_metric, #metric{name=f_histogram,
                              data=#histogram{datapoints=Datapoints}}} ->
            AttributeBuckets =
                [{Attributes, Buckets, Min, Max, Sum}
                 || #histogram_datapoint{bucket_counts=Buckets,
                                         attributes=Attributes,
                                         min=Min,
                                         max=Max,
                                         sum=Sum}  <- Datapoints],
            ?assertEqual([], [
                              {#{<<"c">> => <<"b">>}, [0,1,1,2,0,0,0,0,0,0,0,0,0,0,0,0], 5, 10.3, 31.1},
                              {#{}, [0,2,0,0,0,0,0,0,0,0,0,0,0,0,0,0], 1.2, 2.1, 3.3}]
                         -- AttributeBuckets, AttributeBuckets)
    after
        5000 ->
            ct:fail(histogram_receive_timeout)
    end,

    ok.

%% verify the trace_based filter only creates exemplars for measurements taken
%% when there is an active sampled span
trace_based_exemplars(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = test_exemplar_counter,
    CounterDesc = <<"counter description">>,
    CounterUnit = kb,

    CBAttributes = #{<<"c">> => <<"b">>},
    ABDEAttributes = #{<<"a">> => <<"b">>, <<"d">> => <<"e">>},

    Counter = otel_meter:create_counter(Meter, CounterName,
                                        #{description => CounterDesc,
                                          unit => CounterUnit}),
    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = counter,
                             unit = CounterUnit}, Counter),

    Ctx = otel_ctx:get_current(),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2, CBAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 3, ABDEAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 4, CBAttributes)),
    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 5, CBAttributes)),

    ExemplarsTab = exemplars_otel_meter_provider_global,

    [Reader] = otel_meter_server:get_readers(),
    ReaderId = element(2, Reader),

    %% measurements recorded before the first collection so generation is `0'
    Generation0 = 0,

    %% doesn't matter what the last 2 args are we are just creating a fake reservoir
    %% structure so we can easily call collect on it
    ExemplarReservoir = otel_metric_exemplar_reservoir:new(otel_metric_exemplar_reservoir_simple, #{}, fun otel_metric_exemplar_filter:trace_based/6),

    %% no active span so no sampled exemplars
    ?assertEqual([], ets:match(ExemplarsTab, {{test_exemplar_counter, CBAttributes, ReaderId, Generation0}, '$1'})),

    %% bump generation
    otel_meter_server:force_flush(),

    ?with_span(<<"span-1">>, #{}, fun(_) ->
                                          ?assert(otel_span:is_recording(otel_tracer:current_span_ctx())),
                                          ?assertEqual(ok, ?counter_add(CounterName, 3, CBAttributes)),
                                          ?assertEqual(ok, ?counter_add(CounterName, 5, CBAttributes)),
                                          ?assertEqual(ok, ?counter_add(CounterName, 2, CBAttributes))
                                  end),

    Generation1 = 1,
    CBAttributesBinary = term_to_binary(CBAttributes),
    [[_Count1]] = ets:match(ExemplarsTab, {{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation1}, '$1'}),
    Matches1 = otel_metric_exemplar_reservoir:collect(ExemplarReservoir, ExemplarsTab, {stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation1}),

    %% collection deletes the objects
    ?assertEqual([], ets:match(ExemplarsTab, {{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '$1'})),
    ?assertEqual([], ets:match(ExemplarsTab, {{{stream_id(test_exemplar_counter), CBAttributesBinary, ReaderId, Generation0}, '_'}, '$1'})),

    %% default number of exemplars in SimpleFixedReservoir is the number of schedulers
    MaxExemplars = erlang:system_info(schedulers_online),

    %% since there was an active span the measurements were sampled
    ?assertEqual(min(3, MaxExemplars), length(Matches1)),

    otel_meter_server:force_flush(),

    ?assertSumReceive(test_exemplar_counter, <<"counter description">>, kb, [{11, CBAttributes}]),

    ok.

observable_exemplars(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = a_observable_counter,
    CounterDesc = <<"observable counter description">>,
    CounterUnit = kb,

    ?assert(otel_meter_server:add_view(#{instrument_name => CounterName},
                                       #{aggregation_module => otel_aggregation_sum,
                                         attribute_keys => [<<"a">>]})),

    Counter = otel_meter:create_observable_counter(Meter, CounterName,
                                                   fun(_Args) ->
                                                           MeasurementAttributes1 = #{<<"a">> => <<"b">>, <<"f">> => <<"g">>},
                                                           MeasurementAttributes2 = #{<<"c">> => <<"d">>},
                                                           [{4, MeasurementAttributes1},
                                                            {5, MeasurementAttributes2}]
                                                   end,
                                                   [],
                                                   #{description => CounterDesc,
                                                     unit => CounterUnit}),

    ?assertMatch(#instrument{meter = {DefaultMeter,_},
                             module = DefaultMeter,
                             name = CounterName,
                             description = CounterDesc,
                             kind = observable_counter,
                             unit = CounterUnit,
                             callback=_}, Counter),

    otel_meter_server:force_flush(),

    ?assertSumExemplarReceive(CounterName, <<"observable counter description">>, kb, [{4, #{<<"a">> => <<"b">>}, 
                                                                                       [{4, #{<<"f">> => <<"g">>}}]},
                                                                                      {5, #{}, [{5, #{<<"c">> => <<"d">>}}]}]),

    otel_meter_server:force_flush(),

    ?assertSumExemplarReceive(CounterName, <<"observable counter description">>, kb, [{4, #{<<"a">> => <<"b">>}, [{4, #{<<"f">> => <<"g">>}}]},
                                                                                       {5, #{}, [{5, #{<<"c">> => <<"d">>}}]}]),

    ok.

simple_producer(_Config) ->
    otel_meter_server:force_flush(),

    ?assertSumReceive(external_counter_1, <<"external counter description">>, kb,
                      [{50, #{<<"a">> => <<"b">>}}]),
    ok.

fail_name_instrument_lookup(_Config) ->
    DefaultMeter = otel_meter_default,

    Meter = opentelemetry_experimental:get_meter(),
    ?assertMatch({DefaultMeter, _}, Meter),

    CounterName = f_counter,
    CounterDesc = <<"macro made counter description">>,
    CounterUnit = kb,

    _Counter = ?create_counter(CounterName, #{description => CounterDesc,
                                              unit => CounterUnit}),

    Ctx = otel_ctx:new(),

    %% attempt to record for counter of same name but different meter
    OtherMeter = opentelemetry_experimental:get_meter(
                   opentelemetry:instrumentation_scope(other_name, undefined, undefined)),
    OtherCounter = otel_meter:lookup_instrument(OtherMeter, CounterName),
    ?assertEqual(false,
                 ?counter_add(OtherCounter, 10.3,
                              #{<<"c">> => <<"b">>})),
    ?assertEqual(undefined, OtherCounter),

    ?assertEqual(ok, otel_counter:add(Ctx, Meter, CounterName, 2.1, #{})),

    otel_meter_server:force_flush(),

    ?assertSumReceive(f_counter, <<"macro made counter description">>, kb,
                      [{2.1, #{}}]),

    ok.

%% An export that outlasts gen_server's default call timeout fails the
%% caller's force_flush, not the meter server.
force_flush_outlasting_the_call_timeout(_Config) ->
    Server = whereis(?GLOBAL_METER_PROVIDER_REG_NAME),
    Meter = opentelemetry_experimental:get_meter(),
    otel_meter:create_counter(Meter, slow_counter, #{}),
    ok = otel_counter:add(otel_ctx:new(), Meter, slow_counter, 1, #{}),
    ?assertExit({timeout, _}, otel_meter_server:force_flush()),
    receive
        {export, Exporter} ->
            ?assertMatch(#instrument{}, otel_meter:create_counter(Meter, counter_added_during_export, #{})),
            Exporter ! export_result
    after
        5000 -> ct:fail(no_export)
    end,
    ?assertEqual(ok, otel_meter_server:force_flush()),
    ?assertEqual(Server, whereis(?GLOBAL_METER_PROVIDER_REG_NAME)).

callback_registered_before_a_reader_registers(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    Counter = otel_observable_counter:create(Meter, a_observable_counter, #{}),
    otel_meter:register_callback(Meter, [Counter],
                                 fun(_) -> [{a_observable_counter, [{4, #{}}]}] end, []),

    ReaderId = make_ref(),
    ReaderConfig = #{exporter => {otel_metric_exporter_pid, {late_reader, self()}},
                     default_temporality_mapping => default_temporality_mapping()},
    {ok, _} = supervisor:start_child(reader_sup(),
                                     #{id => ReaderId,
                                       start => {otel_metric_reader, start_link,
                                                 [ReaderId, ?GLOBAL_METER_PROVIDER_REG_NAME, ReaderConfig]}}),

    otel_meter_server:force_flush(),

    receive
        {late_reader, #metric{name=a_observable_counter, data=#sum{datapoints=Datapoints}}} ->
            ?assertMatch([#datapoint{value=4}], Datapoints)
    after
        5000 -> ct:fail(no_export)
    end.

repeated_callback_registration_converges(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    Counter = otel_observable_counter:create(Meter, a_observable_counter, #{}),
    Self = self(),
    Callback = fun(_) -> Self ! callback_ran, [{a_observable_counter, [{4, #{}}]}] end,
    Server = whereis(?GLOBAL_METER_PROVIDER_REG_NAME),
    ok = otel_meter:register_callback(Meter, [Counter], Callback, []),
    true = erlang:garbage_collect(Server),
    {memory, Before} = erlang:process_info(Server, memory),

    _ = [ok = otel_meter:register_callback(Meter, [Counter], Callback, []) || _ <- lists:seq(1, 10000)],

    true = erlang:garbage_collect(Server),
    {memory, After} = erlang:process_info(Server, memory),
    ?assert(After - Before < 1000000, {Before, After}),

    otel_meter_server:force_flush(),
    ?assertMatch([#datapoint{value=4}], receive_datapoints(a_observable_counter)),
    ?assertEqual(1, count_received(callback_ran)).

measurement_recorded_as_the_application_starts(_Config) ->
    Meter = opentelemetry_experimental:get_meter(),
    _ = otel_meter:create_counter(Meter, a_counter, #{}),
    ?assertEqual(ok, otel_counter:add(otel_ctx:new(), Meter, a_counter, 3, #{})),

    otel_meter_server:force_flush(),

    ?assertMatch([#datapoint{value=3}], receive_datapoints(a_counter)).

receive_datapoints(Name) ->
    receive
        {otel_metric, #metric{name=Name, data=#sum{datapoints=Datapoints}}} -> Datapoints
    after
        5000 -> ct:fail({no_export, Name})
    end.

count_received(Message) ->
    receive
        Message -> 1 + count_received(Message)
    after
        0 -> 0
    end.

init({blocking, Pid}) ->
    {ok, Pid}.

export(_Metrics, _Resource, Pid) ->
    case put(blocked_once, true) of
        undefined ->
            Pid ! {export, self()},
            receive
                export_result -> ok
            end;
        true ->
            ok
    end.

shutdown(_) ->
    ok.

%%

check_observer_results(MetricName, Expected) ->
    receive
        {otel_metric, #metric{name=Name,
                              data=#sum{datapoints=MetricDatapoints}}}
          when MetricName =:= Name ->
            Datapoints =
                [{MetricValue, MetricAttributes, StartTime, Time} ||
                    #datapoint{value=MetricValue,
                               attributes=MetricAttributes,
                               start_time=StartTime,
                               time=Time
                              } <- MetricDatapoints, StartTime =< Time
                ],

            DatapointsWithoutTime = [{V, A} || {V, A, _, _} <- Datapoints],
            ?assert(is_subset(Expected, DatapointsWithoutTime), {Expected, MetricDatapoints}),
            Datapoints
    after
        5000 ->
            ct:fail({metric_receive_timeout, ?LINE})
    end.

is_subset(List1, List2) ->
    sets:is_subset(sets:from_list(List1), sets:from_list(List2)).

stream_id(Name) ->
    [Id] = lists:usort([Id || {_, #stream{name=N, id=Id}} <- ets:tab2list(streams_otel_meter_provider_global), N =:= Name]),
    Id.
