-- One line per object of the exi schema and per property that defines it:
-- relations, columns in table order, constraints, indexes, comments, and any
-- trigger, rule, policy, function or type. A relation also states its replica
-- identity when it is not the default, and an index whether it is valid,
-- ready, or the relation's replica identity; a relation that inherits or is a
-- partition states its parent. Owners,
-- grants, storage and statistics are not part of the shape. EXI's own
-- migration ledger is left out, so a schema reads the same before and after
-- EXI records its baseline.
WITH relations AS (
    SELECT c.oid, c.relname, c.relkind, c.relpersistence, c.relrowsecurity, c.relreplident,
           c.reloptions
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = 'exi'
      AND c.oid IS DISTINCT FROM to_regclass('exi.schema_version')
      AND NOT EXISTS (
          SELECT 1 FROM pg_index AS i
          WHERE i.indexrelid = c.oid AND i.indrelid = to_regclass('exi.schema_version')
      )
), columns AS (
    SELECT r.relname, a.attrelid, a.attnum, a.attname, a.atttypid, a.atttypmod, a.attnotnull,
           a.attidentity, a.attgenerated, a.attcollation,
           row_number() OVER (PARTITION BY a.attrelid ORDER BY a.attnum) AS position
    FROM relations AS r
    JOIN pg_attribute AS a ON a.attrelid = r.oid
    WHERE a.attnum > 0 AND NOT a.attisdropped AND r.relkind NOT IN ('i', 'I')
)
SELECT line FROM (
    SELECT concat_ws(' ', 'relation', relname, 'kind ' || relkind::text,
                     CASE WHEN relpersistence <> 'p' THEN 'persistence ' || relpersistence::text END,
                     CASE WHEN relrowsecurity THEN 'row security' END,
                     CASE WHEN relkind IN ('r', 'p') AND relreplident <> 'd'
                          THEN 'replica identity ' || relreplident::text END,
                     'options ' || array_to_string(reloptions, ',')) AS line
    FROM relations
    UNION ALL
    SELECT concat_ws(' ', 'column', c.relname || '.' || lpad(c.position::text, 3, '0'),
                     c.attname, format_type(c.atttypid, c.atttypmod),
                     CASE WHEN c.attnotnull THEN 'not null' END,
                     'default ' || pg_get_expr(d.adbin, d.adrelid),
                     CASE WHEN c.attidentity <> '' THEN 'identity ' || c.attidentity::text END,
                     CASE WHEN c.attgenerated <> '' THEN 'generated ' || c.attgenerated::text END,
                     'collate ' || co.collname)
    FROM columns AS c
    JOIN pg_type AS t ON t.oid = c.atttypid
    LEFT JOIN pg_attrdef AS d ON d.adrelid = c.attrelid AND d.adnum = c.attnum
    LEFT JOIN pg_collation AS co ON co.oid = c.attcollation AND c.attcollation <> t.typcollation
    UNION ALL
    SELECT concat_ws(' ', 'constraint', r.relname || '.' || k.conname, pg_get_constraintdef(k.oid))
    FROM relations AS r
    JOIN pg_constraint AS k ON k.conrelid = r.oid
    UNION ALL
    SELECT concat_ws(' ', 'index', pg_get_indexdef(i.indexrelid),
                     CASE WHEN NOT i.indisvalid THEN 'invalid' END,
                     CASE WHEN NOT i.indisready THEN 'not ready' END,
                     CASE WHEN i.indisreplident THEN 'replica identity' END)
    FROM relations AS r
    JOIN pg_index AS i ON i.indexrelid = r.oid
    UNION ALL
    SELECT concat_ws(' ', 'inherits', child.relname, parent.relname)
    FROM relations AS child
    JOIN pg_inherits AS h ON h.inhrelid = child.oid
    JOIN pg_class AS parent ON parent.oid = h.inhparent
    UNION ALL
    SELECT concat_ws(' ', 'comment', r.relname || COALESCE('.' || a.attname, ''), d.description)
    FROM relations AS r
    JOIN pg_description AS d ON d.objoid = r.oid AND d.classoid = 'pg_class'::regclass
    LEFT JOIN pg_attribute AS a ON a.attrelid = r.oid AND a.attnum = d.objsubid AND d.objsubid > 0
    UNION ALL
    SELECT concat_ws(' ', 'comment', r.relname || '.' || k.conname, d.description)
    FROM relations AS r
    JOIN pg_constraint AS k ON k.conrelid = r.oid
    JOIN pg_description AS d ON d.objoid = k.oid AND d.classoid = 'pg_constraint'::regclass
    UNION ALL
    SELECT concat_ws(' ', 'comment schema', d.description)
    FROM pg_namespace AS n
    JOIN pg_description AS d ON d.objoid = n.oid AND d.classoid = 'pg_namespace'::regclass
    WHERE n.nspname = 'exi'
    UNION ALL
    SELECT concat_ws(' ', 'trigger', pg_get_triggerdef(t.oid))
    FROM relations AS r
    JOIN pg_trigger AS t ON t.tgrelid = r.oid AND NOT t.tgisinternal
    UNION ALL
    SELECT concat_ws(' ', 'rule', r.relname || '.' || w.rulename)
    FROM relations AS r
    JOIN pg_rewrite AS w ON w.ev_class = r.oid AND w.rulename <> '_RETURN'
    UNION ALL
    SELECT concat_ws(' ', 'policy', r.relname || '.' || p.polname)
    FROM relations AS r
    JOIN pg_policy AS p ON p.polrelid = r.oid
    UNION ALL
    SELECT concat_ws(' ', 'function', p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')')
    FROM pg_proc AS p
    JOIN pg_namespace AS n ON n.oid = p.pronamespace
    WHERE n.nspname = 'exi'
    UNION ALL
    SELECT concat_ws(' ', 'type', t.typname, 'kind ' || t.typtype::text)
    FROM pg_type AS t
    JOIN pg_namespace AS n ON n.oid = t.typnamespace
    WHERE n.nspname = 'exi'
      AND t.typtype <> 'b'
      AND NOT EXISTS (SELECT 1 FROM pg_class AS c WHERE c.oid = t.typrelid AND c.relkind <> 'c')
) AS shape
ORDER BY line COLLATE "C"
