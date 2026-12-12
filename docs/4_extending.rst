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

Ordered-set aggregates
""""""""""""""""""""""

Some aggregates require a clause after the function call. PostgreSQL's
``PERCENTILE_CONT`` takes the fraction inside the parentheses and the
expression to sort in a ``WITHIN GROUP`` clause. Keep both expressions in
the wrapper's arguments so PyPika can discover their fields and replace
table references when reusing the expression.

.. code-block:: python

    from pypika import PostgreSQLQuery, Table
    from pypika.terms import Function

    class PercentileCont(Function):
        is_aggregate = True

        def __init__(self, fraction, sort_expression):
            super().__init__('PERCENTILE_CONT', fraction, sort_expression)

        def get_function_sql(self, **kwargs):
            fraction, sort_expression = self.args
            fraction_sql = self.get_arg_sql(fraction, **kwargs)
            sort_sql = self.get_arg_sql(sort_expression, **kwargs)
            return f'{self.name}({fraction_sql}) WITHIN GROUP (ORDER BY {sort_sql})'

    measurements = Table('measurements')
    query = PostgreSQLQuery.from_(measurements).select(
        PercentileCont(0.5, measurements.reading).as_('median')
    )

.. code-block:: sql

    SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY "reading") "median" FROM "measurements"


Analytic functions
""""""""""""""""""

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

