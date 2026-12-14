# Paperless Knowledge Graph

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

The archive owner explores connections among people, organizations, places, dates and records. A visit can start with curiosity or with a specific question.

## Product purpose

Paperless-ngx holds the documents. The graph lets a reader follow relationships across documents, inspect a source, and distinguish a statement from an inference.

## Operating context

The reader can start at an entity, expand branches, scan the archive map, compare dates, inspect every link in a table, or trace a path. Ask connects answers to citations. Documents and Entities support source and identity review. Status and Logs help the operator check the index.

## Constraints

- Keep the reader's place when inspecting evidence or changing views. Make the extent of a filtered or capped result visible.
- Preserve all eight answer states, including Interrupted, and the distinction between stated and inferred support. Withhold answer text when the server withholds an answer.
- Keep Focus as the default graph view while the archive map remains a preview.
- Support both themes, keyboard navigation, reduced motion and a phone layout with equivalent lists.
- Use synthetic documents for visual tests. The fixtures in `frontend/tests` demonstrate behavior. They cannot measure accuracy on a personal archive.
