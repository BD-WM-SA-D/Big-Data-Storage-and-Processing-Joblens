-- staging.int_job_totals – bảng trung gian (không phải contract): mẫu số cho các mart theo năm.
-- total_jobs: số tin đại diện theo (năm, ngành); benefit_jobs: số tin trong đó có trường quyền lợi không rỗng
-- (mẫu số của mart_benefit_share_yearly – tin không ghi quyền lợi không bị coi là "không hứa").
select
    year,
    category_source,
    count(*) as total_jobs,
    count_if(has_benefits) as benefit_jobs
from {{ ref('int_unique_jobs') }}
group by year, category_source
