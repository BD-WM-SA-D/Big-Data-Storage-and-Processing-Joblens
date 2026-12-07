-- gold.mart_skill_demand_yearly – contract joblens/schemas/tables/gold/mart_skill_demand_yearly.yaml 0.1.0
-- Nhu cầu kỹ năng theo năm × nhóm ngành (UC002 trên Tinix: chỉ có năm đăng). Kỹ năng từ silver.job_skills
-- (enrich_jobs, từ điển WM). Đếm theo job_uid; bỏ synthetic.
-- * year = năm của posted_date, lùi về năm của first_seen_ts (Tinix đường lô: 01/01 của năm đăng; đường luồng:
--   lúc replay – năm 2026).
-- * Khoảng tin cậy 95% Wilson cho share; chênh lệch so với năm trước kèm khoảng tin cậy Newcombe (phương pháp 10,
--   ghép hai khoảng Wilson). yoy_significant khi khoảng đó không chứa 0 và |chênh| ≥ 1 điểm % – cùng quy tắc với
--   bài nhu cầu kỹ năng của Web Mining, để hai bên không gọi "xu hướng" khác nhau trên cùng dữ liệu.
-- * Năm trước có tin nhưng không có kỹ năng này: share năm trước = 0 (vẫn tính chênh lệch và khoảng tin cậy).
{% set z = 1.959964 %}
with jobs as (
    select
        p.job_uid,
        year(coalesce(p.posted_date, cast(p.first_seen_ts as date))) as year,
        coalesce(p.category_source, 'unknown') as category_source
    from {{ source('silver', 'job_postings') }} p
    where p.source <> 'synthetic'
),

job_skills as (
    select distinct j.job_uid, j.year, j.category_source, s.skill_id
    from jobs j
    join {{ source('silver', 'job_skills') }} s on s.job_uid = j.job_uid
),

counts as (
    select year, category_source, skill_id, count(*) as job_count
    from job_skills group by year, category_source, skill_id
    union all
    select year, 'ALL', skill_id, count(*) from job_skills group by year, skill_id
),

totals as (
    select year, category_source, count(*) as total_jobs from jobs group by year, category_source
    union all
    select year, 'ALL', count(*) from jobs group by year
),

-- (năm, ngành, kỹ năng) của năm có kỹ năng và năm liền trước → năm trước có tin mà thiếu kỹ năng thì share = 0
-- (dòng share 0 chỉ dùng để so, bị lọc khỏi kết quả; năm không có tin bị loại khi nối với totals)
grid as (
    select year, category_source, skill_id from counts
    union
    select year - 1, category_source, skill_id from counts
),

wilson as (
    select
        g.year, g.category_source, g.skill_id,
        coalesce(c.job_count, 0) as job_count,
        t.total_jobs,
        1e0 * coalesce(c.job_count, 0) / t.total_jobs as p
    from grid g
    join totals t on t.year = g.year and t.category_source = g.category_source
    left join counts c on c.year = g.year and c.category_source = g.category_source and c.skill_id = g.skill_id
),

ci as (
    select
        *,
        (p + {{ z }} * {{ z }} / (2e0 * total_jobs)
         - {{ z }} * sqrt(p * (1 - p) / total_jobs + {{ z }} * {{ z }} / (4e0 * total_jobs * total_jobs)))
        / (1 + {{ z }} * {{ z }} / total_jobs) as lo,
        (p + {{ z }} * {{ z }} / (2e0 * total_jobs)
         + {{ z }} * sqrt(p * (1 - p) / total_jobs + {{ z }} * {{ z }} / (4e0 * total_jobs * total_jobs)))
        / (1 + {{ z }} * {{ z }} / total_jobs) as hi
    from wilson
),

joined as (
    select
        c.*,
        pv.p as p_prev, pv.lo as lo_prev, pv.hi as hi_prev,
        c.p - pv.p as d
    from ci c
    left join ci pv
        on pv.year = c.year - 1 and pv.category_source = c.category_source and pv.skill_id = c.skill_id
    where c.job_count > 0
)

select
    j.year,
    j.skill_id,
    coalesce(k.label, j.skill_id) as skill_label,
    j.category_source,
    j.job_count,
    j.total_jobs,
    j.p as share,
    greatest(j.lo, 0e0) as share_ci_low,
    least(j.hi, 1e0) as share_ci_high,
    case when j.p_prev is null then null else 100e0 * j.d end as yoy_change,
    case
        when j.p_prev is null then null
        else abs(j.d) >= 0.01
            and (
                j.d - sqrt(power(j.p - j.lo, 2) + power(j.hi_prev - j.p_prev, 2)) > 0
                or j.d + sqrt(power(j.hi - j.p, 2) + power(j.p_prev - j.lo_prev, 2)) < 0
            )
    end as yoy_significant
from joined j
left join {{ ref('dim_skill') }} k on k.skill_id = j.skill_id
