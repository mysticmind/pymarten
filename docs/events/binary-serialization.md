# Binary Serialization

Events are stored as JSON. For those that are many or large, a binary format such as MessagePack or Protocol Buffers can be smaller and faster:

snippet: sample_binary_serializer

snippet: sample_use_binary_serializer

- Events that were stored as JSON before can still be read. To convert them, [rewrite](./rewriting) them.
- Queries cannot look into binary data.
- .NET can read the events if it uses the same format for them.
