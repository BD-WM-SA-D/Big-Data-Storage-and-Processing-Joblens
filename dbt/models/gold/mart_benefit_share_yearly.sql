-- gold.mart_benefit_share_yearly – contract joblens/schemas/tables/gold/mart_benefit_share_yearly.yaml 0.2.1
-- Tỉ lệ tin hứa từng nhóm đãi ngộ theo năm × nhóm ngành, từ silver.job_benefits (enrich_jobs, luật WM).
-- * Mẫu số: tin có trường benefits không rỗng – tin không ghi quyền lợi không bị coi là "không hứa".
-- * Chỉ tin đại diện sau bỏ trùng (silver.job_dedup); một tin nhắc một nhóm nhiều câu vẫn tính một lần; bỏ synthetic.
-- đếm theo (năm, ngành, nhóm) đã tính sẵn một lần ở staging.int_benefit_job_counts (lý do: xem file đó)
with counts as (
    select year, category_source, benefit_group, job_count from {{ ref('int_benefit_job_counts') }}
    union all
    select year, 'ALL', benefit_group, sum(job_count) from {{ ref('int_benefit_job_counts') }}
    group by year, benefit_group
),

totals as (
    select year, category_source, benefit_jobs as total_jobs from {{ ref('int_job_totals') }}
    where benefit_jobs > 0
    union all
    select year, 'ALL', sum(benefit_jobs) from {{ ref('int_job_totals') }} group by year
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
