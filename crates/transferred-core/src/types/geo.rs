use geoarrow_schema::{Crs, Edges as GeoArrowEdges, Metadata, WkbType};
use std::sync::Arc;

/// Column-level geometry metadata: edge interpretation and optional EPSG code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Geo {
    /// How edges between vertices are interpolated.
    pub edges: Edges,
    /// Optional EPSG spatial reference code (for example, `4326`).
    pub epsg: Option<i32>,
}

impl Geo {
    /// Creates geometry metadata with the given edge model and optional EPSG code.
    pub const fn new(edges: Edges, epsg: Option<i32>) -> Self {
        Self { edges, epsg }
    }

    pub(crate) fn to_wkb(self) -> WkbType {
        let crs = self.epsg.map_or_else(Crs::default, |code| {
            Crs::from_authority_code(format!("EPSG:{code}"))
        });

        let edges = match self.edges {
            Edges::Planar => None,
            Edges::Spherical => Some(GeoArrowEdges::Spherical),
        };
        let metadata = Arc::new(Metadata::new(crs, edges));

        WkbType::new(metadata)
    }
}

/// How edges between geometry vertices are interpolated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Edges {
    /// Straight edges on a flat plane (SQL `GEOMETRY`).
    Planar,
    /// Geodesic edges on a sphere (SQL `GEOGRAPHY`).
    Spherical,
}
