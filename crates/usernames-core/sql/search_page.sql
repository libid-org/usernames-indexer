-- A search page: the keys its groups select, in rank order and cut to the
-- page, then each hit's row and whether it is its holder's name. The groups
-- and the cut follow this head; search_page_end.sql closes it.
SELECT k.grp, h.chain_id, h.platform_id, h.handle_node, h.id_node, h.handle, h.owner,
       (p.handle_node IS NOT NULL) AS published
FROM (
