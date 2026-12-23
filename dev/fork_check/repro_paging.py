"""Ingest identical documents twice into a real Weaviate server and report what the second run does."""
from __future__ import annotations

import sys
from unittest import mock

from airflow.providers.weaviate.hooks.weaviate import WeaviateHook

DOCS, CHUNKS = 6, 450


def rows():
    return [
        {"source": f"doc-{d}", "text": f"document {d} chunk {c}"} for d in range(DOCS) for c in range(CHUNKS)
    ]


hook = WeaviateHook(conn_id="weaviate_default")
hook.delete_collections("PagingDocs")
from weaviate.classes.config import Configure, DataType, Property

hook.create_collection(
    "PagingDocs",
    vectorizer_config=Configure.Vectorizer.none(),
    properties=[
        Property(name="source", data_type=DataType.TEXT, tokenization=None),
        Property(name="text", data_type=DataType.TEXT),
    ],
)


def ingest(existing):
    written = []
    real = WeaviateHook.batch_data

    def spy(self, *args, **kwargs):
        written.append(len(kwargs["data"]))
        return real(self, *args, **kwargs)

    with mock.patch.object(WeaviateHook, "batch_data", spy):
        hook.create_or_replace_document_objects(
            data=rows(), collection_name="PagingDocs", document_column="source", existing=existing, verbose=True
        )
    return sum(written)


print("RESULT first run wrote", ingest("replace"))
try:
    ingest("error")
    print("RESULT existing=error, unchanged data: ok")
except ValueError as e:
    print("RESULT existing=error, unchanged data raised:", str(e)[:120])
for n in range(3):
    print(f"RESULT existing=replace, unchanged data, run {n + 2} wrote", ingest("replace"))
hook.conn.close()
sys.exit(0)
