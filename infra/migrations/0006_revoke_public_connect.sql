-- 业务库 contexta 对 PUBLIC 关掉 CONNECT
--   —— 把「控制面 / state / 业务」三条边界的同一个方向补齐。
--
-- PG 默认把 CONNECT 授予 PUBLIC：**任何角色**（哪怕刚建出来、一条 GRANT 都没给）
-- 都能连进每一个库。所以在 sqlmesh 库上写的 `REVOKE CONNECT ... FROM PUBLIC`
-- 只解决了那一侧；业务库这一侧一直是开的。
--
-- 症状有多隐蔽：控制面角色 contexta_dagster 能连进 contexta，只是没有表权限。
-- 「连得上但动不了」不算边界 —— 连进去就能读 pg_catalog、能看表名、能把
-- 「权限没给」和「权限给错了」的区别试出来。真正的边界只有一个判据：**连不上**。
--
-- 这一条是 m9（run storage）④ 的双向权限断言逼出来的：写断言之前以为
-- 「业务角色进不了控制面库，控制面角色进不了 state 库」就已经对称了，
-- 断言一跑，红了 —— 才发现漏的是业务库这一侧。
--
-- 谁还进得来：见 0004 —— contexta_model 有显式 GRANT CONNECT。
-- 超级用户（PG_USER）天然绕过。其余角色一律进不来，包括 control/state 两个角色。
-- 新增角色要连业务库，就在同一条迁移链里显式 GRANT，不要回来放开 PUBLIC。

REVOKE CONNECT ON DATABASE contexta FROM PUBLIC;
