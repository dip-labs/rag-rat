//! `/api/chunk/text` composition: a narrow, non-healing projection of the query crate reader.

use serde::Serialize;

use crate::index::IndexDatabase;

#[derive(Debug, Serialize)]
pub struct LensChunkText {
    pub chunk_id: i64,
    pub text: String,
}

impl IndexDatabase {
    /// Read stored chunk text without live revalidation, healing, or any write-bearing
    /// augmentation.
    pub fn lens_chunk_text(&self, chunk_id: i64) -> anyhow::Result<Option<LensChunkText>> {
        Ok(rag_rat_query::read_chunk(self.storage.connection(), chunk_id)?
            .map(|chunk| LensChunkText { chunk_id: chunk.chunk_id, text: chunk.text }))
    }
}
