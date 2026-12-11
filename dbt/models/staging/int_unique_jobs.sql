-- staging.int_unique_jobs – bảng trung gian (không phải contract): mỗi tin một dòng, chỉ tin đại diện sau bỏ trùng.
-- * Bỏ trùng theo silver.job_dedup (dedup_jobs – luật tinix/clean.py của WM, contract 0.2.0): giữ tin có
--   dup_group_id = job_uid; tin chưa có dòng job_dedup (dedup chưa chạy, nguồn mới) coi là đại diện.
-- * Bỏ synthetic. year = năm posted_date, lùi về năm first_seen_ts (Tinix đường lô: 01/01 năm đăng; đường luồng: lúc
--   replay – năm 2026).
-- Tách bảng để các mart theo năm chỉ nối với bảng hẹp này một lần (Trino không lưu tạm CTE – bài học 6.3).
select
    p.job_uid,
    year(coalesce(p.posted_date, cast(p.first_seen_ts as date))) as year,
    coalesce(p.category_source, 'unknown') as category_source,
    length(trim(coalesce(p.benefits, ''))) > 0 as has_benefits
from {{ source('silver', 'job_postings') }} p
left join {{ source('silver', 'job_dedup') }} d on d.job_uid = p.job_uid
where p.source <> 'synthetic'
  and (d.job_uid is null or d.dup_group_id = p.job_uid)
