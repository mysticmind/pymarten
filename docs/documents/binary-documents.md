# Binary Data

A field of type `BinaryData` holds a file or other large content. It is stored as bytes in a column of its own instead of in the
JSON, where it would take a third more space:

snippet: sample_binary_document

snippet: sample_store_binary

The content is read with the document. If you often need the document without it, keep the content in another document with the same id.
Queries cannot look into the bytes.
