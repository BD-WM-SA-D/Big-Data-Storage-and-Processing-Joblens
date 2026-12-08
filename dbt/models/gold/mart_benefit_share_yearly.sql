-- gold.mart_benefit_share_yearly – contract joblens/schemas/tables/gold/mart_benefit_share_yearly.yaml 0.1.0
-- Tỉ lệ tin hứa từng nhóm đãi ngộ theo năm × nhóm ngành, từ silver.job_benefits (enrich_jobs, luật WM).
-- * Mẫu số: tin có trường benefits không rỗng – tin không ghi quyền lợi không bị coi là "không hứa".
-- * Đếm theo job_uid (một tin nhắc một nhóm nhiều câu vẫn tính một lần); bỏ synthetic.
with jobs as (
    select
        p.job_uid,
        year(coalesce(p.posted_date, cast(p.first_seen_ts as date))) as year,
        coalesce(p.category_source, 'unknown') as category_source
    from {{ source('silver', 'job_postings') }} p
    where p.source <> 'synthetic' and length(trim(coalesce(p.benefits, ''))) > 0
),

-- đếm theo (năm, ngành, nhóm) đã tính sẵn một lần ở staging.int_benefit_job_counts (lý do: xem file đó)
counts as (
    select year, category_source, benefit_group, job_count from {{ ref('int_benefit_job_counts') }}
    union all
    select year, 'ALL', benefit_group, sum(job_count) from {{ ref('int_benefit_job_counts') }}
    group by year, benefit_group
),

totals as (
    select year, category_source, count(*) as total_jobs from jobs group by year, category_source
    union all
    select year, 'ALL', count(*) from jobs group by year
)

select
    c.year,
    c.benefit_group,
    c.category_source,
    c.job_count,
    t.total_jobs,
    1e0 * c.job_count / t.total_jobs as share
from counts c
join totals t on t.year = c.year and t.category_source = c.category_source
