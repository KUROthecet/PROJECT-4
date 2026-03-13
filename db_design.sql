
-- 1. Bảng ánh xạ Product ID -> Tên sản phẩm
CREATE TABLE IF NOT EXISTS dim_products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name TEXT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Bảng ánh xạ TLD -> Tên quốc gia (ánh xạ từ domain)
CREATE TABLE IF NOT EXISTS dim_countries (
    country_code VARCHAR(10) PRIMARY KEY, -- fr, de, cl...
    country_name TEXT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- REPORT 1: Top 10 product_id có lượt view cao nhất trong ngày
-- ============================================================
CREATE TABLE IF NOT EXISTS top_products_daily (
    report_date   DATE        NOT NULL,
    product_id    VARCHAR(50) NOT NULL,
    view_count    BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (report_date, product_id)
);

-- ============================================================
-- REPORT 2: Top 10 quốc gia có lượt view cao nhất trong ngày
-- ============================================================
CREATE TABLE IF NOT EXISTS top_countries_daily (
    report_date   DATE        NOT NULL,
    country       VARCHAR(100) NOT NULL,
    view_count    BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (report_date, country)
);

-- ============================================================
-- REPORT 3: Top 5 referrer_url có lượt view cao nhất trong ngày
-- ============================================================
CREATE TABLE IF NOT EXISTS top_referrers_daily (
    report_date   DATE         NOT NULL,
    referrer_url  TEXT         NOT NULL,
    view_count    BIGINT       NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (report_date, referrer_url)
);

-- ============================================================
-- REPORT 4: Với 1 quốc gia bất kỳ: danh sách store_id + lượt view
--           sắp xếp giảm dần theo view_count
-- ============================================================
CREATE TABLE IF NOT EXISTS store_views_by_country (
    report_date   DATE        NOT NULL,
    country       VARCHAR(100) NOT NULL,
    store_id      VARCHAR(50) NOT NULL,
    view_count    BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (report_date, country, store_id)
);

-- Index để query nhanh theo quốc gia
CREATE INDEX IF NOT EXISTS idx_store_views_country
    ON store_views_by_country (report_date, country, view_count DESC);

-- ============================================================
-- REPORT 5: Phân bổ view theo giờ của 1 product_id bất kỳ trong ngày
-- ============================================================
CREATE TABLE IF NOT EXISTS product_views_by_hour (
    report_date   DATE        NOT NULL,
    product_id    VARCHAR(50) NOT NULL,
    hour          SMALLINT    NOT NULL CHECK (hour >= 0 AND hour <= 23),
    view_count    BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (report_date, product_id, hour)
);

-- Index để query nhanh theo product_id
CREATE INDEX IF NOT EXISTS idx_product_views_pid
    ON product_views_by_hour (report_date, product_id);

-- ============================================================
-- REPORT 6: Lượt view theo giờ của từng browser + os
-- ============================================================
CREATE TABLE IF NOT EXISTS browser_os_views_by_hour (
    report_date   DATE        NOT NULL,
    browser       VARCHAR(100) NOT NULL,
    os            VARCHAR(100) NOT NULL,
    hour          SMALLINT    NOT NULL CHECK (hour >= 0 AND hour <= 23),
    view_count    BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (report_date, browser, os, hour)
);

-- Index để query nhanh theo browser hoặc os
CREATE INDEX IF NOT EXISTS idx_browser_os_views_browser
    ON browser_os_views_by_hour (report_date, browser, hour);
CREATE INDEX IF NOT EXISTS idx_browser_os_views_os
    ON browser_os_views_by_hour (report_date, os, hour);


