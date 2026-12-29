# Paging and Streaming

## Pages by number

snippet: sample_paging

`Page` also has `number`, `size`, `has_previous`, and `first` and `last`, which are the positions of its items among all results.

## Pages by cursor

High page numbers get slow, and items shift when others are added. `page_after` goes on after the last item instead. Sort by something that
is unique in the end, such as the id:

snippet: sample_cursor_paging

The cursor of a `CursorPage` is text that can go into a URL. It only fits a query with the same order.

## Streaming

`stream` reads the results in batches, so that not all of them have to be in memory:

snippet: sample_stream

It uses a connection until the loop ends. If you may leave early, wrap it in `aclosing`:

snippet: sample_stream_partly
