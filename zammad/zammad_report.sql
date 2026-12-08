-- Выгружаем все тикеты.
-- Идентичность тикета — number: guid нестабилен (Zammad перегенерировал UUID
-- при миграции, пересечение guid между tickets и tickets_updates = 0).
-- Из tickets_updates берём только последнюю версию каждого тикета (distinct on),
-- она побеждает базу, если свежее; тикеты, которых нет в базе, тоже включаем.
with latest_updates as (
  select distinct on (number) *
  from zammad.tickets_updates
  order by number, updated_at desc
)
,uniontickets as (
  select t.*
  from zammad.tickets t
  left join latest_updates lu on t.number = lu.number
  where lu.number is null or lu.updated_at <= t.updated_at

  union all

  select lu.*
  from latest_updates lu
  inner join zammad.tickets t on t.number = lu.number
  where lu.updated_at > t.updated_at

  union all

  select lu.*
  from latest_updates lu
  left join zammad.tickets t on t.number = lu.number
  where t.number is null
)
,info as (
	select
		number
		,owner_id::text
		,created_at
		,first_response_at
		-- average first response time (Среднее время ответа)
		,round(extract(epoch from (first_response_at::timestamp - created_at::timestamp)) / 60) as AFRT
		-- average resolution time (Среднее время решения проблемы)
		,round(extract(epoch from (close_at::timestamp - created_at::timestamp)) / 60) as ART
		-- закрыт ли тикет
		,case
			when close_at is not null then 1
			else 0
		end as is_closed
		-- был ли ответ у тикета
		,case
			when first_response_at is not Null then 1
			else 0
		end is_answered
		-- был ли закрыт без взятия в работу оператором
		,case
			when state = 'closed' and owner_id = 1 then 1
			else 0
		end as closed_without_work
	from uniontickets
	order by number
)
,daily as (
select
	to_char(created_at, 'yyyy-mm') as created_mnth
	,to_char(created_at, 'yyyy-mm-dd') as created_dt
	,owner_id
	,sum(AFRT)/sum(case when AFRT is not null then 1 else 0 end) as AFRT -- среднее время ответа
	,sum(ART)/sum(case when ART is not null then 1 else 0 end) as ART -- среднее время закрытия заявки
	,count(distinct number) as tickets_count--кол-во обращений
	,sum(is_closed) as close_count -- кол-во закрытых обращений
	,sum(is_closed)::decimal/count(distinct number) as CR -- close rate. Доля закрытых обращений
	,sum(case when is_answered = 0 then 1 else 0 end) as non_answered_ticket_count -- кол-во неотвеченных обращений
	,round((sum(case when is_answered = 0 then 1 else 0 end)::decimal/count(distinct number)), 2) as NA_rate -- доля неотвеченных обращений
	,sum(case when closed_without_work = 1 then 1 else 0 end) as closed_without_work_count -- кол-во тикетов, закрытых без обращения
,percentile_cont(0.5) within group (order by AFRT) as AFRT_p50
,percentile_cont(0.9) within group (order by AFRT) as AFRT_p90
,percentile_cont(0.5) within group (order by ART) as ART_p50
,percentile_cont(0.9) within group (order by ART) as ART_p90
from info
group by created_mnth, created_dt, owner_id
order by created_mnth, created_dt, owner_id
)
,monthly as (
select
	to_char(created_at, 'yyyy-mm') as created_mnth
	,owner_id
	,sum(AFRT)/sum(case when AFRT is not null then 1 else 0 end) as AFRT -- среднее время ответа
	,sum(ART)/sum(case when ART is not null then 1 else 0 end) as ART -- среднее время закрытия заявки
	,count(distinct number) as tickets_count --кол-во обращений
	,sum(is_closed) as close_count -- кол-во закрытых обращений
	,sum(is_closed)::decimal/count(distinct number) as CR -- close rate. Доля закрытых обращений
	,sum(case when is_answered = 0 then 1 else 0 end) as non_answered_ticket_count -- кол-во неотвеченных обращений
	,round((sum(case when is_answered = 0 then 1 else 0 end)::decimal/count(distinct number)), 2) as NA_rate -- доля неотвеченных обращений
	,sum(case when closed_without_work = 1 then 1 else 0 end) as closed_without_work_count -- кол-во тикетов, закрытых без обращения
,percentile_cont(0.5) within group (order by AFRT) as AFRT_p50
,percentile_cont(0.9) within group (order by AFRT) as AFRT_p90
,percentile_cont(0.5) within group (order by ART) as ART_p50
,percentile_cont(0.9) within group (order by ART) as ART_p90
from info
group by created_mnth, owner_id
order by created_mnth, owner_id
)
,total_daily_without_groupby as (
	select
		to_char(created_at, 'yyyy-mm') as created_mnth
		,to_char(created_at, 'yyyy-mm-dd') as created_dt
		,'total' as owner_id
		,sum(AFRT)/sum(case when AFRT is not null then 1 else 0 end) as AFRT -- среднее время ответа
		,sum(ART)/sum(case when ART is not null then 1 else 0 end) as ART -- среднее время закрытия заявки
		,count(distinct number) as tickets_count--кол-во обращений
		,sum(is_closed) as close_count -- кол-во закрытых обращений
		,sum(is_closed)::decimal/count(distinct number) as CR -- close rate. Доля закрытых обращений
		,sum(case when is_answered = 0 then 1 else 0 end) as non_answered_ticket_count -- кол-во неотвеченных обращений
		,round((sum(case when is_answered = 0 then 1 else 0 end)::decimal/count(distinct number)), 2) as NA_rate -- доля неотвеченных обращений
		,sum(case when closed_without_work = 1 then 1 else 0 end) as closed_without_work_count -- кол-во тикетов, закрытых без обращения
,percentile_cont(0.5) within group (order by AFRT) as AFRT_p50
,percentile_cont(0.9) within group (order by AFRT) as AFRT_p90
,percentile_cont(0.5) within group (order by ART) as ART_p50
,percentile_cont(0.9) within group (order by ART) as ART_p90
	from info
	group by created_mnth, created_dt
	order by created_mnth, created_dt
)
,total_monthly_without_groupby as (
	select
		to_char(created_at, 'yyyy-mm') as created_mnth
		,'total' as owner_id
		,sum(AFRT)/sum(case when AFRT is not null then 1 else 0 end) as AFRT -- среднее время ответа
		,sum(ART)/sum(case when ART is not null then 1 else 0 end) as ART -- среднее время закрытия заявки
		,count(distinct number) as tickets_count--кол-во обращений
		,sum(is_closed) as close_count -- кол-во закрытых обращений
		,sum(is_closed)::decimal/count(distinct number) as CR -- close rate. Доля закрытых обращений
		,sum(case when is_answered = 0 then 1 else 0 end) as non_answered_ticket_count -- кол-во неотвеченных обращений
		,round((sum(case when is_answered = 0 then 1 else 0 end)::decimal/count(distinct number)), 2) as NA_rate -- доля неотвеченных обращений
		,sum(case when closed_without_work = 1 then 1 else 0 end) as closed_without_work_count -- кол-во тикетов, закрытых без обращения
,percentile_cont(0.5) within group (order by AFRT) as AFRT_p50
,percentile_cont(0.9) within group (order by AFRT) as AFRT_p90
,percentile_cont(0.5) within group (order by ART) as ART_p50
,percentile_cont(0.9) within group (order by ART) as ART_p90
	from info
	group by created_mnth
	order by created_mnth
)
select *
from
	(
		select
			m.created_mnth as created_mnth
			,d.created_dt as created_dt
			,d.owner_id as owner_id
			,d.AFRT as daily_AFRT
			,m.AFRT as monthly_AFRT
			,d.ART as daily_ART
			,m.ART as monthly_ART
			,d.tickets_count as daily_ticket_count
			,m.tickets_count as monthly_tickets_count
			,d.close_count as daily_close_count
			,m.close_count as monthly_close_count
			,d.CR as daily_CR
			,m.CR as monthly_CR
			,d.non_answered_ticket_count as daily_non_answered_ticket_count
			,m.non_answered_ticket_count as monthly_non_answered_ticket_count
			,d.NA_rate as daily_NA_rate
			,m.NA_rate as monthly_NA_rate
			,d.closed_without_work_count as daily_closed_without_work_count
,d.AFRT_p50 as daily_AFRT_p50
,d.AFRT_p90 as daily_AFRT_p90
,d.ART_p50 as daily_ART_p50
,d.ART_p90 as daily_ART_p90
			,m.closed_without_work_count as monthly_closed_without_work_count
,m.AFRT_p50 as monthly_AFRT_p50
,m.AFRT_p90 as monthly_AFRT_p90
,m.ART_p50 as monthly_ART_p50
,m.ART_p90 as monthly_ART_p90
		from
			daily d
			inner join monthly m
				on d.created_mnth = m.created_mnth
				and d.owner_id = m.owner_id
		union all
		select
			m.created_mnth as created_mnth
			,d.created_dt as created_dt
			,d.owner_id as owner_id
			,d.AFRT as daily_AFRT
			,m.AFRT as monthly_AFRT
			,d.ART as daily_ART
			,m.ART as monthly_ART
			,d.tickets_count as daily_ticket_count
			,m.tickets_count as monthly_tickets_count
			,d.close_count as daily_close_count
			,m.close_count as monthly_close_count
			,d.CR as daily_CR
			,m.CR as monthly_CR
			,d.non_answered_ticket_count as daily_non_answered_ticket_count
			,m.non_answered_ticket_count as monthly_non_answered_ticket_count
			,d.NA_rate as daily_NA_rate
			,m.NA_rate as monthly_NA_rate
			,d.closed_without_work_count as daily_closed_without_work_count
,d.AFRT_p50 as daily_AFRT_p50
,d.AFRT_p90 as daily_AFRT_p90
,d.ART_p50 as daily_ART_p50
,d.ART_p90 as daily_ART_p90
			,m.closed_without_work_count as monthly_closed_without_work_count
,m.AFRT_p50 as monthly_AFRT_p50
,m.AFRT_p90 as monthly_AFRT_p90
,m.ART_p50 as monthly_ART_p50
,m.ART_p90 as monthly_ART_p90
		from
			total_daily_without_groupby d
			inner join total_monthly_without_groupby m
				on d.created_mnth = m.created_mnth
	)
