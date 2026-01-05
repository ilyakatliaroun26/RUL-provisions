
      
        
            
        delete from "n26"."credit_risk_playground"."bp_forbearance_m_v2_v2"
    where (unique_key) in (
        select distinct unique_key
        from "bp_forbearance_m_v2_v2__dbt_tmp153830990210" as DBT_INTERNAL_SOURCE
    )
    
    ;
    

    insert into "n26"."credit_risk_playground"."bp_forbearance_m_v2_v2" ("user_id", "instrument_id", "reportdate", "credit_creation_date", "bal", "initialpd", "dpd_at_credit_decision", "cb_report_date", "cb_provider", "cb_rating", "forbearance_reason", "etl_updated", "unique_key", "product_flag")
        (
            select "user_id", "instrument_id", "reportdate", "credit_creation_date", "bal", "initialpd", "dpd_at_credit_decision", "cb_report_date", "cb_provider", "cb_rating", "forbearance_reason", "etl_updated", "unique_key", "product_flag"
            from "bp_forbearance_m_v2_v2__dbt_tmp153830990210"
        )
  