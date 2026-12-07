-- app-DB 追踪示例业务表
--
-- 使用前提：
--   1. 先执行 app-db-setup 建追踪表：
--        python cli.py -c config.yaml app-db-setup -n <主库节点>
--      它只建 public._app_db_tracking 和 public.sp_track_write。
--   2. 本文件只建“示例业务表”，不建追踪表；不要在生产库直接执行。
--   3. 建表语句按 Kingbase Oracle 兼容模式编写；其他模式按需调整类型。

-- ---------------------------------------------------------------------------
-- A. 最小单表：jmeter_tracking.jmx
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.jmeter_probe (
    id  varchar(64) PRIMARY KEY,
    v   integer
);

-- ---------------------------------------------------------------------------
-- B. 多表：jmeter_tracking_tab1_5.jmx
--    五张表结构相同，每轮向五张表各写一行。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.tab1 (
    id    integer PRIMARY KEY,
    name  varchar(64),
    age   integer,
    c     text
);
CREATE TABLE IF NOT EXISTS public.tab2 (
    id    integer PRIMARY KEY,
    name  varchar(64),
    age   integer,
    c     text
);
CREATE TABLE IF NOT EXISTS public.tab3 (
    id    integer PRIMARY KEY,
    name  varchar(64),
    age   integer,
    c     text
);
CREATE TABLE IF NOT EXISTS public.tab4 (
    id    integer PRIMARY KEY,
    name  varchar(64),
    age   integer,
    c     text
);
CREATE TABLE IF NOT EXISTS public.tab5 (
    id    integer PRIMARY KEY,
    name  varchar(64),
    age   integer,
    c     text
);

-- ---------------------------------------------------------------------------
-- C. serial 主键：jmeter_tracking_ha67.jmx
--    id 由数据库生成，业务 SQL 用 INSERT ... RETURNING id，
--    追踪记录也用同一条 SQL 的 CTE 写入，保证同一事务。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.test_cluster (
    id     serial PRIMARY KEY,
    ctime  timestamp
);

-- ---------------------------------------------------------------------------
-- D. 转账：jmeter_tracking_transfer.jmx
--    account 是账户余额表，history 是转账流水表。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.account (
    id     integer NOT NULL,
    name   varchar(30),
    money  numeric(10,2),
    CONSTRAINT account_pk PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS public.history (
    id     varchar(32) NOT NULL,
    aid    varchar(32),
    dt     varchar(19),
    money  numeric(10,2),
    ty     varchar(10),
    CONSTRAINT history_pk PRIMARY KEY (id)
);

-- 原始转账过程：一次调用完成两条 UPDATE + 两条 history INSERT。
CREATE OR REPLACE PROCEDURE public.trans(
    p1_id   IN VARCHAR2,
    p2_id   IN VARCHAR2,
    p_money IN NUMERIC
) AS
    v_count integer;
    v_money numeric;
BEGIN
    IF p_money <= 0 THEN
        raise_application_error(-20000, '转账金额不能为0');
    END IF;

    SELECT count(1) INTO v_count FROM public.account WHERE id = p1_id;
    IF v_count = 0 THEN
        raise_application_error(-20000, '转出账号不正确');
    END IF;

    SELECT count(1) INTO v_count FROM public.account WHERE id = p2_id;
    IF v_count = 0 THEN
        raise_application_error(-20000, '转入账号不正确');
    END IF;

    SELECT money INTO v_money FROM public.account WHERE id = p1_id;
    IF p_money > v_money THEN
        raise_application_error(-20000, '转账金额不够');
    END IF;

    UPDATE public.account SET money = money - p_money WHERE id = p1_id;
    UPDATE public.account SET money = money + p_money WHERE id = p2_id;

    INSERT INTO public.history(id, aid, dt, money, ty)
    VALUES (SYS_GUID(), p1_id, TO_CHAR(SYSDATE, 'yyyy-mm-dd hh24:mi:ss'),
            0 - p_money, '转出');

    INSERT INTO public.history(id, aid, dt, money, ty)
    VALUES (SYS_GUID(), p2_id, TO_CHAR(SYSDATE, 'yyyy-mm-dd hh24:mi:ss'),
            p_money, '转入');
END;
/

-- 带追踪的转账过程：先执行 trans，再在同一个事务里为两个账户写追踪记录。
-- history 的主键由 trans 里的 SYS_GUID() 生成，调用方拿不到，因此这里只追踪
-- account；如果必须追踪 history，需要把 trans 改成返回两个 history.id。
CREATE OR REPLACE PROCEDURE public.trans_tracked(
    p1_id   IN VARCHAR2,
    p2_id   IN VARCHAR2,
    p_money IN NUMERIC,
    p_batch IN VARCHAR2,
    p_txn   IN VARCHAR2,
    p_req   IN VARCHAR2
) AS
    v_json text;
BEGIN
    CALL public.trans(p1_id, p2_id, p_money);

    SELECT to_jsonb(a) INTO v_json
    FROM public.account a WHERE a.id = p1_id;
    PERFORM public.sp_track_write(
        p_batch, 'UPDATE', 'account',
        jsonb_build_object('id', p1_id)::text,
        v_json, p_txn, p_req);

    SELECT to_jsonb(a) INTO v_json
    FROM public.account a WHERE a.id = p2_id;
    PERFORM public.sp_track_write(
        p_batch, 'UPDATE', 'account',
        jsonb_build_object('id', p2_id)::text,
        v_json, p_txn, p_req);
END;
/

-- ---------------------------------------------------------------------------
-- E. 准备转账账户（按需执行）
-- ---------------------------------------------------------------------------
-- INSERT INTO public.account(id, name, money)
-- SELECT i, 'test_user' || i, 100000
-- FROM generate_series(1, 10000) AS i;
