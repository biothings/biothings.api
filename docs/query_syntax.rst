Query syntax
============

Pass the search expression as the ``q`` parameter of a GET request to the
query endpoint. The searchable fields depend on the API. Check the API's
metadata or its own query reference for available field names.

The BioThings query builder passes ordinary text expressions to Elasticsearch.
Unqualified terms search the configured fields. Separate terms are combined
with AND by default. Use double quotes around a phrase, such as
``"cell cycle"``, to search for the words together.

Search a field
--------------

Use ``field:value`` to restrict a term to a field. For example, an API with
a ``symbol`` field can accept ``symbol:CDK2``. Dot-separated names can
address mapped subfields where the API exposes them.

Combine and group terms with uppercase ``AND``, ``OR``, and ``NOT``::

    (symbol:CDK2 OR symbol:CDK4) AND taxid:9606

Parentheses make the intended grouping explicit.

Ranges and wildcards
--------------------

Use square brackets for inclusive range boundaries and curly braces for
exclusive boundaries. For a numeric field called ``length``,
``length:[100 TO 200]`` includes both boundary values.

In a term, ``*`` matches zero or more characters and ``?`` matches one
character. For example, ``symbol:CDK*`` is a prefix search. Matching depends
on the field mapping and analyzer.

Escape literal characters and encode the URL
--------------------------------------------

A backslash escapes a query operator that should be matched literally. For
example, use ``label:alpha\:beta`` to include a literal colon in the value.
URL-encode the whole parameter when sending it in a request. An HTTP client
can do this for you:

.. code-block:: bash

   curl --get 'http://localhost:8000/v1/query' \
     --data-urlencode 'q=(symbol:CDK2 OR symbol:CDK4) AND taxid:9606'

See the `Elasticsearch query string reference
<https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-query-string-query#query-string-syntax>`_
for additional operators and reserved characters. The `MyGene.info query
reference <https://docs.mygene.info/en/latest/doc/query_service.html#query-syntax>`_
illustrates how one BioThings API applies the syntax to its own fields.
