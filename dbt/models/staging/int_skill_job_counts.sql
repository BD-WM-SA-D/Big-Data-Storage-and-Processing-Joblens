-- staging.int_skill_job_counts – bảng trung gian (không phải contract) cho gold.mart_skill_demand_yearly.
-- Số tin có kỹ năng theo (năm, nhóm ngành, kỹ năng); bỏ synthetic, đếm theo job_uid.
-- Vì sao tách bảng: Trino không lưu tạm CTE – mart dùng phần đếm này 3–6 lần (grid, wilson, ci năm trước) nên phép
-- nối silver.job_postings × silver.job_skills chạy lại từng ấy lần cùng lúc. Với ~611 nghìn tin Tinix, gold chạm
-- trần 600 MB/node của Trino rồi Trino ngừng phản hồi (dbt_build_gold 2026-12-09). Tính một lần ở đây, mart chỉ đọc
-- bảng nhỏ. Bỏ trùng (job_uid, skill_id) TRƯỚC khi nối để bảng băm nhỏ.
with jobs as (
    select
        p.job_uid,
        year(coalesce(p.posted_date, cast(p.first_seen_ts as date))) as year,
        coalesce(p.category_source, 'unknown') as category_source
    from {{ source('silver', 'job_postings') }} p
    where p.source <> 'synthetic'
),

pairs as (
    select distinct job_uid, skill_id from {{ source('silver', 'job_skills') }}
)

select j.year, j.category_source, s.skill_id, count(*) as job_count
from pairs s
join jobs j on j.job_uid = s.job_uid
group by j.year, j.category_source, s.skill_id
