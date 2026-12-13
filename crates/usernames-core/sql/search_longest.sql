SELECT max(length(handle)) FROM names.handles
WHERE owner IS NOT NULL AND handle IS NOT NULL
