-- staging.int_benefit_job_counts – bảng trung gian (không phải contract) cho gold.mart_benefit_share_yearly.
-- Số tin hứa từng nhóm đãi ngộ theo (năm, nhóm ngành, nhóm đãi ngộ); chỉ tin đại diện sau bỏ trùng có trường benefits
-- không rỗng (staging.int_unique_jobs), một tin nhắc một nhóm nhiều câu vẫn tính một lần.
-- Vì sao tách bảng: xem int_skill_job_counts.sql. Lần chạy 2026-12-09 mart này hỏng với EXCEEDED_LOCAL_MEMORY_LIMIT
-- (600 MB: HashAggregation 346 MB + HashBuilder 132 MB) khi bỏ trùng SAU phép nối 3,28 triệu dòng silver.job_benefits;
-- bỏ trùng (job_uid, benefit_group) trước khi nối và chỉ nối một lần.
with pairs as (
    select distinct job_uid, benefit_group from {{ source('silver', 'job_benefits') }}
)

select j.year, j.category_source, b.benefit_group, count(*) as job_count
from pairs b
join {{ ref('int_unique_jobs') }} j on j.job_uid = b.job_uid
where j.has_benefits
group by j.year, j.category_source, b.benefit_group
