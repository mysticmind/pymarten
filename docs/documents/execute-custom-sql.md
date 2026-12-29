# Your Own SQL in a Session

`queue_sql` adds a statement to the next save, in the same transaction as everything else. It takes a template string, whose values are sent as
parameters:

snippet: sample_queue_sql

Statements run in the order in which you queue them. To read with SQL, see [SQL](./querying/sql). If your code needs the connection
itself, use a [transaction participant](./sessions#your-own-transaction).
