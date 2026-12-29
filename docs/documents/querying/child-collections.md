# Lists and Dictionaries

## Lists of values

snippet: sample_query_lists

## Lists of objects

A condition for an item is a function that gets it. It is called once, to build the SQL:

snippet: sample_query_items

There are also `min`, `max` and `average`:

snippet: sample_query_item_extremes

## Dictionaries

snippet: sample_query_dictionaries

`keys()` and `values()` can be used like lists.

## A row for each item

`each` turns the items of a list into rows, to select, group or sort by them:

snippet: sample_each
