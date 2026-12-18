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

Operators not included in PyPika
""""""""""""""""""""""""""""""""""""

PyPika may not include certain operators used in SQL, such as the ``<->``, ``<#>`` or ``<=>`` operators often used in extensions. To incorporate these operators, you can utilize a custom ``ArithmeticExpression`` from ``pypika.terms``.

Custom Operator: ``<->`` for Distance Calculation
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For instance, consider a scenario where you want to use the ``<->`` operator in an ``ORDER BY`` clause for geographic distance calculation. You can define this operator using a custom ``ArithmeticExpression``.

.. code-block:: python

    from pypika import Field, Query
    from pypika.terms import ArithmeticExpression

    # Wrapper class for the custom operator
    class CustomOperator:
        value: str = "<->"  # Define your operator here

    # Preparing the operands
    left_operand = Field("left_operand_field")
    right_operand = Field("right_operand_field")

    # Creating the custom ArithmeticExpression
    orderby_expression = ArithmeticExpression(CustomOperator, left_operand, right_operand)

Using the Custom Operator in a Query
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

With the custom operator defined, you can now incorporate it into your PyPika queries. For example:

.. code-block:: python

    # Constructing the query with the custom ORDER BY clause
    query = Query.from_("your_table").select("your_columns").orderby(orderby_expression)

    # The resulting SQL query will be similar to:
    # SELECT "your_columns" FROM "your_table" ORDER BY "left_operand_field" <-> "right_operand_field"

Adapting to Other Operators
^^^^^^^^^^^^^^^^^^^^^^^^^^^

This method is not limited to the ``<->`` operator. You can adapt it for any other operator by changing the ``value`` in the ``CustomOperator`` class. This allows for a flexible approach to integrate various operators that are not natively supported in PyPika.


