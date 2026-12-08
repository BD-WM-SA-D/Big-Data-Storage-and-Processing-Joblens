-- staging.int_benefit_job_counts – bảng trung gian (không phải contract) cho gold.mart_benefit_share_yearly.
-- Số tin hứa từng nhóm đãi ngộ theo (năm, nhóm ngành, nhóm đãi ngộ); chỉ tin có trường benefits không rỗng, bỏ
-- synthetic, một tin nhắc một nhóm nhiều câu vẫn tính một lần.
-- Vì sao tách bảng: xem int_skill_job_counts.sql. Lần chạy 2026-12-09 mart này hỏng với EXCEEDED_LOCAL_MEMORY_LIMIT
-- (600 MB: HashAggregation 346 MB + HashBuilder 132 MB) khi bỏ trùng SAU phép nối 3,28 triệu dòng silver.job_benefits;
-- bỏ trùng (job_uid, benefit_group) trước khi nối và chỉ nối một lần.
with jobs as (
    select
        p.job_uid,
        year(coalesce(p.posted_date, cast(p.first_seen_ts as date))) as year,
        coalesce(p.category_source, 'unknown') as category_source
    from {{ source('silver', 'job_postings') }} p
    where p.source <> 'synthetic' and length(trim(coalesce(p.benefits, ''))) > 0
),

pairs as (
    select distinct job_uid, benefit_group from {{ source('silver', 'job_benefits') }}
)

select j.year, j.category_source, b.benefit_group, count(*) as job_count
from pairs b
join jobs j on j.job_uid = b.job_uid
group by j.year, j.category_source, b.benefit_group
