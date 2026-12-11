-- gold.mart_salary_role_region – contract joblens/schemas/tables/gold/mart_salary_role_region.yaml 0.1.1
-- Mặt bằng lương theo tháng × nhóm nghề × cấp bậc × tỉnh/thành, có dòng tổng 'ALL' cho từng chiều (UC003).
-- Ghi chú:
-- * job_count đếm theo job_uid: WM bỏ dedup từ 28/11 (BD issue #5) nên không đổi sang dup_group_id nữa.
-- * Tin nhiều địa điểm được tách thành nhiều dòng (mỗi tỉnh một lần – location_codes không lặp). Nhóm có chiều tỉnh:
--   mỗi tin một dòng → count(*). Nhóm 'ALL' theo tỉnh: chỉ lấy dòng tỉnh đầu tiên của tin (is_first_loc) → mỗi tin
--   đúng một lần, kể cả phân vị lương và tỉ lệ thỏa thuận.
--   Trước 11/12/2026 dùng count(distinct job_uid) trên 8 grouping set: với ~600 nghìn tin Tinix, MarkDistinct của
--   Trino cần 367 MB, vượt trần 600 MB/node rồi Trino ngừng phản hồi (bài học 6.3).
-- * Trung điểm lương: (min+max)/2; chỉ có một cận thì dùng cận đó. Phân vị null khi có lương < 5 tin.
-- * Bỏ tin synthetic (fixtures). Tin VietJobs giữ lại – tháng của chúng là tháng nạp (docs/13).
{{ config(properties={"partitioning": "ARRAY['month']"}) }}

with jobs as (
    select
        job_uid,
        cast(date_trunc('month', coalesce(posted_date, cast(first_seen_ts as date))) as date) as month,
        coalesce(category_source, 'unknown') as category_source,
        coalesce(level_code, 'unknown') as level_code,
        case when cardinality(location_codes) = 0 then array['unknown'] else location_codes end as locs,
        salary_is_negotiable,
        case
            when salary_min_vnd is not null and salary_max_vnd is not null then (salary_min_vnd + salary_max_vnd) / 2
            else coalesce(salary_min_vnd, salary_max_vnd)
        end as salary_mid_vnd
    from {{ source('silver', 'job_postings') }}
    where source <> 'synthetic'
),

exploded as (
    select j.*, loc as location_code, loc = j.locs[1] as is_first_loc
    from jobs j
    cross join unnest(j.locs) as t (loc)
),

agg as (
    select
        month,
        coalesce(category_source, 'ALL') as category_source,
        coalesce(level_code, 'ALL') as level_code,
        coalesce(location_code, 'ALL') as location_code,
        grouping(location_code) = 0 as by_location,
        count(*) as rows_loc,
        count_if(is_first_loc) as rows_job,
        count_if(salary_mid_vnd is not null) as salary_rows_loc,
        count_if(is_first_loc and salary_mid_vnd is not null) as salary_rows_job,
        approx_percentile(salary_mid_vnd, 0.25) as p25_loc,
        approx_percentile(salary_mid_vnd, 0.50) as p50_loc,
        approx_percentile(salary_mid_vnd, 0.75) as p75_loc,
        approx_percentile(salary_mid_vnd, 0.25) filter (where is_first_loc) as p25_job,
        approx_percentile(salary_mid_vnd, 0.50) filter (where is_first_loc) as p50_job,
        approx_percentile(salary_mid_vnd, 0.75) filter (where is_first_loc) as p75_job,
        avg(case when salary_is_negotiable then 1e0 else 0e0 end) as negotiable_loc,  -- double (1.0 là DECIMAL(2,1))
        avg(case when salary_is_negotiable then 1e0 else 0e0 end) filter (where is_first_loc) as negotiable_job
    from exploded
    group by grouping sets (
        (month, category_source, level_code, location_code),
        (month, category_source, level_code),
        (month, category_source, location_code),
        (month, level_code, location_code),
        (month, category_source),
        (month, level_code),
        (month, location_code),
        (month)
    )
),

picked as (
    select
        month, category_source, level_code, location_code,
        case when by_location then rows_loc else rows_job end as job_count,
        case when by_location then salary_rows_loc else salary_rows_job end as salary_job_count,
        case when by_location then p25_loc else p25_job end as p25,
        case when by_location then p50_loc else p50_job end as p50,
        case when by_location then p75_loc else p75_job end as p75,
        case when by_location then negotiable_loc else negotiable_job end as negotiable_share
    from agg
)

select
    month,
    category_source,
    level_code,
    location_code,
    job_count,
    case when salary_job_count >= 5 then cast(p25 as bigint) end as salary_p25_vnd,
    case when salary_job_count >= 5 then cast(p50 as bigint) end as salary_median_vnd,
    case when salary_job_count >= 5 then cast(p75 as bigint) end as salary_p75_vnd,
    negotiable_share
from picked
