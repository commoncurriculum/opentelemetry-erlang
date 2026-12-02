%% A sum aggregation whose collect of an instrument's default stream first adds
%% a view for that instrument, so the stream is retired while the reader is
%% walking the streams table, as a concurrent `add_view' can do.
-module(retire_on_collect_aggregation).

-behaviour(otel_aggregation).

-export([init/2,
         aggregate/7,
         collect/4]).

-include("otel_view.hrl").

init(Stream, Attributes) ->
    otel_aggregation_sum:init(Stream, Attributes).

aggregate(Ctx, Tab, ExemplarsTab, Stream, Value, Attributes, DroppedAttributes) ->
    otel_aggregation_sum:aggregate(Ctx, Tab, ExemplarsTab, Stream, Value, Attributes, DroppedAttributes).

collect(Tab, ExemplarsTab, Stream=#stream{id={_, Name, undefined}}, Generation) ->
    case get({retired, Name}) of
        undefined ->
            put({retired, Name}, true),
            true = otel_meter_server:add_view(list_to_atom(atom_to_list(Name) ++ "_view"),
                                              #{instrument_name => Name},
                                              #{aggregation_module => otel_aggregation_sum});
        true ->
            ok
    end,
    otel_aggregation_sum:collect(Tab, ExemplarsTab, Stream, Generation).
