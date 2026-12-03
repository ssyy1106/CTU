import argparse
import configparser
import csv
import datetime
import logging
from collections import defaultdict

from helper import DBContext, _init, get_config_file


DAY_COLUMNS = [
    ("monday", 0),
    ("tuesday", 1),
    ("wednesday", 2),
    ("thursday", 3),
    ("friday", 4),
    ("saturday", 5),
    ("sunday", 6),
]


def parse_args():
    parser = argparse.ArgumentParser(description="按店铺/部门/班次统计迟到人数并导出 CSV")
    parser.add_argument(
        "--ref-date",
        default=None,
        help="参考日期，格式 YYYY-MM-DD。默认使用今天。",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="输出 CSV 路径。默认自动生成文件名。",
    )
    return parser.parse_args()


def parse_ref_date(ref_date_str: str | None) -> datetime.date:
    if not ref_date_str:
        return datetime.date.today()
    return datetime.datetime.strptime(ref_date_str, "%Y-%m-%d").date()


def get_last_8_complete_weeks(ref_date: datetime.date):
    current_week_monday = ref_date - datetime.timedelta(days=ref_date.weekday())
    oldest_week_start = current_week_monday - datetime.timedelta(weeks=8)
    weeks = []
    for idx in range(8):
        week_start = oldest_week_start + datetime.timedelta(weeks=idx)
        week_end = week_start + datetime.timedelta(days=6)
        weeks.append((idx + 1, week_start, week_end))
    return weeks


def normalize_name(value) -> str:
    return str(value).strip() if value is not None else ""


def safe_date(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()
    if not text:
        return None
    return datetime.datetime.strptime(text[:10], "%Y-%m-%d").date()


def safe_float(value) -> float:
    if value is None:
        return 0.0
    text = str(value).strip()
    if not text:
        return 0.0
    try:
        return float(text)
    except ValueError:
        return 0.0


def parse_time_to_minutes(value):
    text = normalize_name(value)
    if not text or text == "00:00":
        return None
    try:
        hour, minute = map(int, text.split(":"))
        return hour * 60 + minute
    except Exception:
        return None


def format_minutes(value: int) -> str:
    return f"{value // 60:02d}:{value % 60:02d}"


def get_bucket_name(diff_minutes: int) -> str:
    if diff_minutes <= 0:
        return "on_time"
    if 1 <= diff_minutes <= 5:
        return "late_1_5"
    if 6 <= diff_minutes <= 10:
        return "late_6_10"
    if 11 <= diff_minutes <= 14:
        return "late_11_14"
    return "late_15_plus"


def load_departments(cursor):
    cursor.execute("SELECT id, parentid, departmentName FROM sysdepartment")
    rows = cursor.fetchall()

    departments = {}
    children = defaultdict(list)
    for row in rows:
        dept_id = row[0]
        parent_id = row[1]
        name = normalize_name(row[2])
        departments[dept_id] = {
            "id": dept_id,
            "parentid": parent_id,
            "name": name,
        }
        children[parent_id].append(dept_id)

    return departments, children


def find_child_by_name(children, departments, parent_id, target_name):
    target_lower = target_name.lower()
    for child_id in children.get(parent_id, []):
        if departments[child_id]["name"].lower() == target_lower:
            return child_id
    return None


def build_org_context(departments, children):
    btrust_id = None
    for dept_id, dept in departments.items():
        if dept["name"].lower() == "btrust":
            btrust_id = dept_id
            break

    if btrust_id is None:
        raise RuntimeError("sysdepartment 中未找到顶层部门 Btrust")

    management_id = find_child_by_name(children, departments, btrust_id, "Management")
    operation_id = find_child_by_name(children, departments, btrust_id, "Operation")
    hq_id = find_child_by_name(children, departments, management_id, "HQ") if management_id else None

    if operation_id is None:
        raise RuntimeError("sysdepartment 中未找到 Btrust/Operation 部门")

    store_ids = set(children.get(operation_id, []))
    if hq_id is not None:
        store_ids.add(hq_id)

    return {
        "btrust_id": btrust_id,
        "management_id": management_id,
        "operation_id": operation_id,
        "hq_id": hq_id,
        "store_ids": store_ids,
    }


def get_ancestor_chain(dept_id, departments):
    chain = []
    seen = set()
    current_id = dept_id
    while current_id and current_id in departments and current_id not in seen:
        chain.append(current_id)
        seen.add(current_id)
        current_id = departments[current_id]["parentid"]
    return chain


def resolve_store_and_department(dept_id, departments, org_context):
    if dept_id not in departments:
        return None, None

    chain = get_ancestor_chain(dept_id, departments)
    store_id = None

    for current_id in chain:
        if current_id in org_context["store_ids"]:
            store_id = current_id
            break

    if store_id is None:
        return None, None

    if dept_id == store_id:
        report_dept_id = store_id
    else:
        report_dept_id = store_id
        for current_id in chain:
            parent_id = departments[current_id]["parentid"]
            if parent_id == store_id:
                report_dept_id = current_id
                break

    store_name = departments[store_id]["name"]
    report_dept_name = departments[report_dept_id]["name"]
    return store_name, report_dept_name


def fetch_first_punch_map(cursor, start_date: datetime.date, end_date: datetime.date):
    sql = """
        SELECT
            CAST(btrustid AS VARCHAR(64)) AS btrustid,
            CONVERT(date, punchdate) AS punch_day,
            MIN(CAST(hour AS INT) * 60 + CAST(minute AS INT)) AS first_punch_minutes
        FROM syspunch
        WHERE punchdate >= ? AND punchdate <= ?
        GROUP BY CAST(btrustid AS VARCHAR(64)), CONVERT(date, punchdate)
    """
    cursor.execute(sql, (start_date.isoformat(), end_date.isoformat()))

    result = {}
    for row in cursor.fetchall():
        btrustid = normalize_name(row[0])
        punch_day = safe_date(row[1])
        first_punch_minutes = int(row[2]) if row[2] is not None else None
        if btrustid and punch_day and first_punch_minutes is not None:
            result[(btrustid, punch_day)] = first_punch_minutes
    return result


def fetch_shift_rows(cursor, first_week_start: datetime.date, last_week_start: datetime.date):
    sql = """
        SELECT
            CAST(u.btrustid AS VARCHAR(64)) AS btrustid,
            u.departmentid,
            s.periodBegin,
            sd.mondaybegin, sd.mondaytotalhours,
            sd.tuesdaybegin, sd.tuesdaytotalhours,
            sd.wednesdaybegin, sd.wednesdaytotalhours,
            sd.thursdaybegin, sd.thursdaytotalhours,
            sd.fridaybegin, sd.fridaytotalhours,
            sd.saturdaybegin, sd.saturdaytotalhours,
            sd.sundaybegin, sd.sundaytotalhours
        FROM sysshiftdetail sd
        INNER JOIN sysshift s ON sd.shiftid = s.id
        INNER JOIN sysuser u ON sd.userid = u.id
        WHERE s.periodBegin >= ? AND s.periodBegin <= ?
          AND u.btrustid IS NOT NULL
          AND u.departmentid IS NOT NULL
    """
    cursor.execute(sql, (first_week_start.isoformat(), last_week_start.isoformat()))
    return cursor.fetchall()


def accumulate_stats(shift_rows, punch_map, departments, org_context, week_index_map):
    stats = defaultdict(lambda: {
        "scheduled_count": 0,
        "punched_count": 0,
        "missing_punch_count": 0,
        "on_time": 0,
        "late_1_5": 0,
        "late_6_10": 0,
        "late_11_14": 0,
        "late_15_plus": 0,
    })

    for row in shift_rows:
        btrustid = normalize_name(row[0])
        department_id = row[1]
        period_begin = safe_date(row[2])
        if not btrustid or not period_begin:
            continue

        week_no = week_index_map.get(period_begin)
        if week_no is None:
            continue

        store_name, report_dept_name = resolve_store_and_department(department_id, departments, org_context)
        if not store_name or not report_dept_name:
            continue

        for idx, (_, day_offset) in enumerate(DAY_COLUMNS):
            begin_value = row[3 + idx * 2]
            total_hours_value = row[4 + idx * 2]

            scheduled_minutes = parse_time_to_minutes(begin_value)
            total_hours = safe_float(total_hours_value)
            if scheduled_minutes is None or total_hours <= 0:
                continue

            work_date = period_begin + datetime.timedelta(days=day_offset)
            first_punch_minutes = punch_map.get((btrustid, work_date))
            key = (
                week_no,
                store_name,
                report_dept_name,
            )
            stats[key]["scheduled_count"] += 1
            if first_punch_minutes is None:
                stats[key]["missing_punch_count"] += 1
                continue

            stats[key]["punched_count"] += 1
            bucket_name = get_bucket_name(first_punch_minutes - scheduled_minutes)
            stats[key][bucket_name] += 1

    return stats


def write_csv(output_path, weeks, stats):
    week_meta = {
        week_no: (week_start, week_end)
        for week_no, week_start, week_end in weeks
    }

    headers = [
        "周次",
        "周期开始",
        "周期结束",
        "店",
        "部门",
        "总排班人数",
        "有打卡人数",
        "未打卡人数",
        "按时(<=排班时间)",
        "迟到1-5分钟",
        "迟到6-10分钟",
        "迟到11-14分钟",
        "迟到15分钟及以上",
    ]

    sorted_keys = sorted(
        stats.keys(),
        key=lambda x: (x[0], x[1], x[2]),
    )

    with open(output_path, "w", newline="", encoding="utf-8-sig") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(headers)

        for key in sorted_keys:
            week_no, store_name, report_dept_name = key
            week_start, week_end = week_meta[week_no]
            item = stats[key]
            writer.writerow([
                f"第{week_no}周",
                week_start.isoformat(),
                week_end.isoformat(),
                store_name,
                report_dept_name,
                item["scheduled_count"],
                item["punched_count"],
                item["missing_punch_count"],
                item["on_time"],
                item["late_1_5"],
                item["late_6_10"],
                item["late_11_14"],
                item["late_15_plus"],
            ])


def build_default_output_path(ref_date: datetime.date):
    return f"late_stats_{ref_date.isoformat()}.csv"


def main():
    args = parse_args()
    ref_date = parse_ref_date(args.ref_date)
    weeks = get_last_8_complete_weeks(ref_date)
    first_week_start = weeks[0][1]
    last_week_start = weeks[-1][1]
    last_week_end = weeks[-1][2]
    week_index_map = {week_start: week_no for week_no, week_start, _ in weeks}
    output_path = args.output or build_default_output_path(ref_date)

    config_file = get_config_file()
    config = configparser.ConfigParser()
    config.read(config_file)
    _init(config)

    with DBContext() as conn:
        cursor = conn.cursor()
        departments, children = load_departments(cursor)
        org_context = build_org_context(departments, children)
        punch_map = fetch_first_punch_map(cursor, first_week_start, last_week_end)
        shift_rows = fetch_shift_rows(cursor, first_week_start, last_week_start)
        stats = accumulate_stats(shift_rows, punch_map, departments, org_context, week_index_map)

    write_csv(output_path, weeks, stats)
    print(f"CSV 已生成: {output_path}")
    print(f"统计区间: {first_week_start.isoformat()} ~ {last_week_end.isoformat()}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
