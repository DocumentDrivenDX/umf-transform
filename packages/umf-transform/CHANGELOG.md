# Changelog

## Unreleased

### Excel review

`export-excel` writes a workbook that keeps the whole document (review format 4), and `import-excel` applies only the cells and rows that changed. Workbooks written by 0.1.0a1 still import as before.

Limits, and what the previous workbook allowed that this one does not:

- The primary key is edited only on `Review Overview`; the `Columns` sheet has no primary-key column.
- A column, module or record cannot be renamed, or a column removed, while its old name or id is used anywhere else in the document, including a same-named column of another table and words in free text. Change that use in the same pass, or make the change in the document.
- Values cannot be swapped within one column in one pass: make the swap in two passes.
