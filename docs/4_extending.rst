Extending PyPika
----------------

.. include:: ../README.rst
    :start-after: _appendix_start:
    :end-before:  _appendix_end:


SQL Functions not included in PyPika
""""""""""""""""""""""""""""""""""""

PyPika includes a couple of the most common SQL functions, but due to many differences between different SQL databases,
many are not included. Any SQL function can be implemented in PyPika by extended the ``pypika.terms.Function`` class.

When defining SQL function wrappers, it is necessary to define the name of the SQL function as well as the arguments it
requires.


.. code-block:: python

    from pypika.terms import Function

    class CurDate(Function):
        def __init__(self, alias=None):
            super(CurDate, self).__init__('CURRENT_DATE', alias=alias)

    q = Query.select(CurDate())


.. code-block:: python

    from pypika.terms import Function

    class DateDiff(Function):
        def __init__(self, interval, start_date, end_date, alias=None):
            super(DateDiff, self).__init__('DATEDIFF', interval, start_date, end_date, alias=alias)


There is also a helper function ``pypika.CustomFunction`` which enables 1-line creation of a SQL function wrapper.

.. code-block:: python

    from pypika import CustomFunction

    customers = Tables('customers')
    DateDiff = CustomFunction('DATE_DIFF', ['interval', 'start_date', 'end_date'])

    q = Query.from_(customers).select(
        customers.id,
        customers.fname,
        customers.lname,
        DateDiff('day', customers.created_date, customers.updated_date)
    )

When a SQL function accepts a variable number of arguments, build its wrapper
for the number of arguments in that call. This Snowflake example flattens a
sequence of key-value pairs. Pass keys as strings and values as table fields
to render SQL string literals and column references, respectively.

.. code-block:: python

    from pypika import CustomFunction, Table
    from pypika.dialects import SnowflakeQuery

    sites = Table('sites').as_('s')
    pairs = [('Name', sites.name), ('Latitude', sites.latitude)]
    args = [arg for pair in pairs for arg in pair]
    object_construct = CustomFunction('OBJECT_CONSTRUCT', [f'arg{i}' for i in range(len(args))])

    query = SnowflakeQuery.from_(sites).select(object_construct(*args).as_('details'))

.. code-block:: sql

    SELECT OBJECT_CONSTRUCT('Name',s.name,'Latitude',s.latitude) "details" FROM sites "s"

Similarly analytic functions can be defined by extending ``pypika.terms.AnalyticFunction``.

.. code-block:: python

    from pypika.terms import AnalyticFunction

    class RowNumber(AnalyticFunction):
        def __init__(self, **kwargs):
            super(RowNumber, self).__init__('ROW_NUMBER', **kwargs)


    expr =

    q = Query.from_(self.table_abc) \
            .select(an.RowNumber()
                        .over(self.table_abc.foo)
                        .orderby(self.table_abc.date))

.. code-block:: sql

    SELECT ROW_NUMBER() OVER(PARTITION BY "foo" ORDER BY "date") FROM "abc"



Joining PostgreSQL table functions
""""""""""""""""""""""""""""""""""

PostgreSQL lets a table function take arguments from the table on its left.
Wrap the function in an ``AliasedQuery`` subclass to make it a join target
and refer to its output fields. Define column aliases when you want to
rename the fields the function returns.

.. code-block:: python

    from pypika import AliasedQuery, PostgreSQLQuery, Schema, Table
    from pypika.terms import Function, LiteralValue
    from pypika.utils import format_alias_sql, format_quotes

    class TableFunction(AliasedQuery):
        def __init__(self, function, alias, *columns):
            super().__init__(alias)
            self.function = function
            self.columns = columns

        def get_sql(self, quote_char=None, with_alias=False, **kwargs):
            sql = self.function.get_sql(quote_char=quote_char, **kwargs)
            if not with_alias:
                return sql
            sql = format_alias_sql(sql, self.alias, quote_char=quote_char, as_keyword=True)
            if self.columns:
                columns = ','.join(format_quotes(column, quote_char) for column in self.columns)
                sql += f'({columns})'
            return sql

An ``ON TRUE`` left join keeps accounts for which the function returns no
rows. Here ``bill.get_account_funds`` returns a column named ``amount``.

.. code-block:: python

    accounts = Table('accounts').as_('a')
    balances = TableFunction(
        Function('get_account_funds', accounts.unique_id, schema=Schema('bill')), 'balance'
    )
    balances_query = (
        PostgreSQLQuery.from_(accounts)
        .left_join(balances).on(LiteralValue('TRUE'))
        .select(accounts.unique_id, balances.amount)
    )

.. code-block:: sql

    SELECT "a"."unique_id","balance"."amount" FROM "accounts" "a" LEFT JOIN "bill".get_account_funds("a"."unique_id") AS "balance" ON TRUE

A cross join emits a row for each element of the account's ``products``
array. In this example ``prd`` names the output column.

.. code-block:: python

    products = TableFunction(Function('UNNEST', accounts.products), 'pr', 'prd')
    products_query = (
        PostgreSQLQuery.from_(accounts)
        .cross_join(products).cross()
        .select(accounts.unique_id, products.prd)
    )

.. code-block:: sql

    SELECT "a"."unique_id","pr"."prd" FROM "accounts" "a" CROSS JOIN UNNEST("a"."products") AS "pr"("prd")
