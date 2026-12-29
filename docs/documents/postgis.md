# Places

With [PostGIS](https://postgis.net) on the server, documents can have places and areas. The types are in `pymarten.geometry`: `Point`, `LineString`, `Polygon`, and
`MultiPoint`, `MultiLineString` and `MultiPolygon`. They are stored as [GeoJSON](https://geojson.org).

snippet: sample_spatial_document

snippet: sample_spatial_index

`spatial` returns a `Spatial`, which makes conditions and distances of a field:

snippet: sample_spatial_query

snippet: sample_spatial_area

`place.contains(shape)` asks whether the shape in the document contains another one.

With `SpatialType.GEOGRAPHY`, the default, PostGIS measures on the globe, in metres. `SpatialType.GEOMETRY` measures on a plane, in the units of the coordinates. That is faster, but degrees are not
equally long everywhere. The index only helps conditions of its own kind.
