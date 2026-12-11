-- staging.int_unique_jobs – bảng trung gian (không phải contract): mỗi tin một dòng, chỉ tin đại diện sau bỏ trùng.
-- * Bỏ trùng theo silver.job_dedup (dedup_jobs – luật tinix/clean.py của WM, contract 0.2.0): giữ tin có
--   dup_group_id = job_uid; tin chưa có dòng job_dedup (dedup chưa chạy, nguồn mới) coi là đại diện.
-- * Chỉ source = 'tinix' (contract gold theo năm 0.2.1): đây là chuỗi năm 2022–2026 trên một nguồn, so được với báo cáo
--   WM. Nguồn khác (VietJobs 48 nghìn tin, crawl TopCV/ITviec) chỉ có năm 2026 – gộp vào sẽ làm 2026 gấp đôi
--   (91.475 so với 42.495 tin Tinix, 11/12/2026) và VietJobs trùng một phần Tinix (WM: 13.474 tin).
-- * year = năm posted_date, lùi về năm first_seen_ts (Tinix đường lô: 01/01 năm đăng; đường luồng: lúc
--   replay – năm 2026).
-- Tách bảng để các mart theo năm chỉ nối với bảng hẹp này một lần (Trino không lưu tạm CTE – bài học 6.3).
select
    p.job_uid,
    year(coalesce(p.posted_date, cast(p.first_seen_ts as date))) as year,
    coalesce(p.category_source, 'unknown') as category_source,
    length(trim(coalesce(p.benefits, ''))) > 0 as has_benefits
from {{ source('silver', 'job_postings') }} p
left join {{ source('silver', 'job_dedup') }} d on d.job_uid = p.job_uid
where p.source = 'tinix'
  and (d.job_uid is null or d.dup_group_id = p.job_uid)
