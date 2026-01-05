{{
  config(
    materialized = "incremental",
    dist='instrument_id',
    sort='etl_updated',
    unique_key="unique_key",
    tags=["retail_provisions"]
    )
}}

with 


forbearance_population as (

select * 
from credit_risk_playground.bp_forbearance_m_v2_v2
) 

, additional_data as (

select 
instrument_id 
, user_id
, reportdate 
, is_default
from credit_risk_playground.bp_retail_provisions_stg_v5_pre_updated   -- from May 2024
where reportdate::date <= '2025-04-30'::date  

union all 

select 
instrument_id 
, user_id
, reportdate 
, is_default
from credit_risk_playground.bp_retail_provisions_stg_v5_pre_updated_ik  
where reportdate::date > '2025-04-30'::date  AND reportdate::date <=  '2025-05-31'::date

union all 


select 
instrument_id 
, user_id
, reportdate 
, is_default
from credit_risk_playground.bp_retail_provisions_stg_v5_pre_updated_v2
where reportdate::date > '2025-05-31'::date 
)

, latest_default_date as (
select 
user_id 
--, c.instrument_id 
, max(reportdate::date) as last_default_date
from additional_data c 
where (is_default = 1) 
group by 1
)

, californium_credit_score as (
select 
user_id 
, rating 
, provider
, requested_on as rev_timestamp
, coalesce(lead(requested_on - interval '0.000001 second', 1) over (partition by user_id order by requested_on), '2100-01-01') as end_timestamp
from private.californium_credit_score_audit_log
order by user_id, requested_on
)

, external_score_im as (
select 
user_id 
, max(least(end_timestamp, last_day(date_add('month', -1, last_day(getdate()))))) as cb_date 
from californium_credit_score
where (
(provider like 'SCHUFA%' and rating in ('N', 'O', 'P')) 
       or (provider like 'CRIF%' and rating in ('P')) 
       )
       and rev_timestamp::date <= last_day(date_add('month', -1, last_day(getdate())))
group by 1 
)

, paccount as (
 select 
 user_id 
, created
, active 
, coalesce(allowance_cents,0) as allowance_cents
, lag(case when active = 1 then allowance_cents
           else 0 end) OVER (PARTITION by z.user_id order by created) as previous_allowance_cents
from etl_reporting.pa_paccount p
inner join dbt.zrh_users z on p.account_id = z.account_id
)

, paccount_ts as ( 
select 
user_id 
, active
, allowance_cents
, created as rev_timestamp 
, coalesce( lead(created) OVER (PARTITION BY user_id ORDER BY created) + interval'-0.000001 seconds' 
                  , '2100-01-01'::timestamp) as end_timestamp 
from paccount
where (previous_allowance_cents IS NULL OR previous_allowance_cents <> allowance_cents)
)

, paccount_im as (
select 
user_id 
, max(least(end_timestamp, last_day(date_add('month', -1, last_day(getdate()))))) as pa_date 
from paccount_ts
where active = 1 and allowance_cents > 0 
and rev_timestamp::date <= last_day(date_add('month', -1, last_day(getdate())))
group by 1 
)

, garnishment as (
  select
  customer_id as user_id
  , max(case when ng.status = 'OPEN' then last_day(date_add('month', -1, last_day(getdate())))
         when ng.status = 'CLOSED' then least(ng.updated,last_day(date_add('month', -1, last_day(getdate())))) end) as g_date
  from nd_garnishment ng
  left join  nd_participant np  on ng.id = np.garnishment_id
  where np.type = 'RESPONDENT' --and ng.status = 'OPEN'
  and ng.created::date <= last_day(date_add('month', -1, last_day(getdate())))
  group by 1 
)

, social_benefits as (
SELECT  
ua.user_id
, max(t.created) as sb_date
FROM etl_reporting.zr_transaction t 
LEFT JOIN cr_account a ON t.account_id = a.id 
INNER JOIN cr_user_account ua USING(account_id) 
WHERE bank_balance_impact > 0 
      AND t.partner_name LIKE '%Bundesagentur%Arbeit%' 
      AND t.partner_name NOT LIKE '%Familienkasse%' 
      AND ' / ' || SUBSTRING(reference_text, 1, 5) = SUBSTRING(reference_text, 15,8) /* ALG2 */ 
      AND a.account_role = 'PRIMARY' AND TRIM(a.status) <> 'CLOSED' 
      AND t.created::date <= last_day(date_add('month', -1, last_day(getdate())))
group by 1
)

, hrc_users as (
select 
user_id 
, max(least(nickel_event_end::timestamp,last_day(date_add('month', -1, last_day(getdate()))))) as hrc_date
from dbt_pii.dash_hrc_history
where nickel_event_start::date <= last_day(date_add('month', -1, last_day(getdate())))
and type = 'addHrc'
group by 1
)

, intensified_managment as (

select 
user_id 
, cb_date as im_date
from external_score_im

union all 

select 
user_id 
, g_date as im_date
from garnishment

union all 

select 
user_id 
, pa_date as im_date
from paccount_im

union all 

select 
user_id 
, sb_date as im_date
from social_benefits


union all 

select 
user_id 
, hrc_date as im_date
from hrc_users
)

, latest_intensified_managment as (
select 
user_id 
, max(im_date) last_im_date 
from intensified_managment
where im_date <=  last_day(date_add('month', -1, last_day(getdate())))
group by 1 
)

, daily_arrears as (
    select 
        a.user_id, 
        b.end_time,
        datediff('day', start_in_arrears::date, b.end_time::date) + 1 as dpd
    from dbt.bp_arrears_reg_aud a
    inner join dwh_cohort_dates b on b.end_time between a.start_in_arrears and a.end_in_arrears
    where b.end_time::date <= last_day(date_add('month', -1, last_day(getdate())))
)

, last_date_in_arrears as (
select 
user_id 
, max(end_time) as last_arr_date
from daily_arrears
where dpd > 5
group by 1 
)

, mmbr_loan_aud as (
select * 
, coalesce(lead(rev_timestamp - interval '0.000001 second', 1) over (partition by encoded_key order by rev_timestamp), '2100-01-01') as end_timestamp
from mmbr_n26_loan_account_aud 
)
 
, mmbr_loan_account_aud as (
select *
from mmbr_loan_aud m 
-- reporting date to the last minute
where date_add('minute'
        , -1
        , date_add('day'
            , 1
            , last_day(
                    date_add('month'
                        , -1
                        , last_day(getdate())
                        )
                    )
            
                ) 
           ) between rev_timestamp and end_timestamp
      )

, total as (
select 
f.instrument_id 
, f.user_id
, f.reportdate
, f.credit_creation_date
, f.forbearance_reason
, a.last_arr_date
, im.last_im_date
, d.last_default_date
, m.account_state
, greatest(f.credit_creation_date, a.last_arr_date, im.last_im_date, d.last_default_date) as cure_period_start_date
from forbearance_population f 
inner join mmbr_loan_account_aud m on f.instrument_id = m.encoded_key
left join latest_default_date d on d.user_id = f.user_id and d.last_default_date::date >= f.credit_creation_date
left join last_date_in_arrears a on f.user_id = a.user_id and a.last_arr_date >= f.credit_creation_date
left join latest_intensified_managment im on im.user_id = f.user_id and im.last_im_date >= f.credit_creation_date
where reportdate::date = last_day(date_add('month', -1, last_day(getdate())))
) 

, final as (
select * 
, case when cure_period_start_date = last_default_date then 'default'
       when cure_period_start_date = last_arr_date then 'arrears'
       when cure_period_start_date = last_im_date then 'intensified_managment'
       when cure_period_start_date = credit_creation_date then 'RP_creation_date'
       end as cure_start_date_reason
, case when account_state = 'CLOSED' then 'Performing - repaid'
       when cure_period_start_date = last_default_date and date_diff('month', cure_period_start_date::date, reportdate::date) <= 12 then 'FBE Non-Performing'
       when cure_period_start_date = last_default_date and date_diff('month', cure_period_start_date::date, reportdate::date) <= 36 then 'FBE Performing'
       when cure_period_start_date = last_default_date then 'Performing'
       when last_default_date is not null and date_diff('month', last_default_date::date, cure_period_start_date::date) <= 12 and date_diff('month', cure_period_start_date::date, reportdate::date) <= 12 then 'FBE Non-Performing'
       when last_default_date is not null and date_diff('month', last_default_date::date, cure_period_start_date::date) <= 12 and date_diff('month', cure_period_start_date::date, reportdate::date) <= 36 then 'FBE Performing'
       when last_default_date is not null and date_diff('month', last_default_date::date, cure_period_start_date::date) <= 12 then 'Performing'
       when date_diff('month', cure_period_start_date::date, reportdate::date) <= 24 then 'FBE Performing'
       else 'Performing' end as fbe_classification
from total 

) 

  select * 
  , getdate() as etl_updated
  , coalesce(instrument_id, '') || coalesce(etl_updated::varchar, '') as unique_key 
  from final 
    {% if is_incremental() %}
  where  etl_updated > (select max(etl_updated) from {{this}})
    {% endif %}