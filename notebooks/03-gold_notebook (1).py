# Databricks notebook source
# MAGIC %md
# MAGIC # Create Gold Schema

# COMMAND ----------

# MAGIC %sql
# MAGIC --Create the gold schema if it does not already exist.
# MAGIC create Schema if not exists workspace.capstone_gold

# COMMAND ----------

# MAGIC %md 
# MAGIC ## Collisions by Year and Month with weather
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Preview of gold table 1: collisions and fatal collisions per month, joined to weather.
# MAGIC -- Counts distinct cases because each silver row is one person, not one collision.
# MAGIC select c.C_YEAR,
# MAGIC        c.C_MNTH,
# MAGIC        count(distinct c.C_CASE) as total_collisions,
# MAGIC        count(distinct case when c.C_SEV ='1' then c.C_CASE end) as fatal_collisions,
# MAGIC        w.mean_temp_c,
# MAGIC        w.total_precip_mm,
# MAGIC        w.total_snowfall_cm
# MAGIC from workspace.capstone_silver.silver_collisions as c 
# MAGIC left join workspace.capstone_silver.silver_weather as w
# MAGIC     on c.C_YEAR = w.C_YEAR 
# MAGIC     and c.C_MNTH = w.C_MNTH 
# MAGIC Group by c.C_YEAR,
# MAGIC          c.C_MNTH,
# MAGIC          w.mean_temp_c,
# MAGIC          w.total_precip_mm,
# MAGIC          w.total_snowfall_cm 
# MAGIC order by c.C_YEAR, 
# MAGIC          c.C_MNTH

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save gold_collisions monthly weather

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold table 1. Business question: how do monthly collisions and fatal collisions relate to weather?
# MAGIC -- Counts distinct cases because each silver row is one person, not one collision.
# MAGIC -- Collisions with an unknown month are excluded, and weather_source keeps the "AI-generated" label with the data.
# MAGIC create or replace table workspace.capstone_gold.gold_collisions_monthly_weather as 
# MAGIC select c.C_YEAR, 
# MAGIC        c.C_MNTH,
# MAGIC        count(distinct c.C_CASE) as total_collisions,
# MAGIC        count(distinct case when c.C_SEV ='1' then  c.C_CASE end) as fatal_collisions,
# MAGIC        w.mean_temp_c,
# MAGIC        w.total_precip_mm,
# MAGIC        w.total_snowfall_cm,
# MAGIC        w.data_source as weather_source
# MAGIC from workspace.capstone_silver.silver_collisions as c
# MAGIC left join workspace.capstone_silver.silver_weather as w
# MAGIC     on c.C_YEAR = w.C_YEAR 
# MAGIC     and c.C_MNTH = w.C_MNTH 
# MAGIC where c.C_MNTH is not null
# MAGIC Group by c.C_YEAR,
# MAGIC          c.C_MNTH,
# MAGIC          w.mean_temp_c,
# MAGIC          w.total_precip_mm,
# MAGIC          w.total_snowfall_cm,
# MAGIC          w.data_source

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify above table

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows, 
# MAGIC        sum(total_collisions) as all_collisions,
# MAGIC        sum(fatal_collisions) as all_fatal 
# MAGIC from workspace.capstone_gold.gold_collisions_monthly_weather 

# COMMAND ----------

# MAGIC %md
# MAGIC ## Collision rates per 100,000 by age group and sex

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Preview of gold table 2: collisions per 100,000 people by year, sex and age group.
# MAGIC -- Step 1 (people): count people, injuries and deaths, excluding dummy records and unknown age or sex.
# MAGIC -- Step 2: join those counts to the population table and convert them to a rate per 100,000.
# MAGIC with people as (
# MAGIC     select C_YEAR,
# MAGIC     P_SEX,
# MAGIC     age_group_start,
# MAGIC     count(*) as people_involved,
# MAGIC     sum(case when P_ISEV ='2' then 1 else 0 end) as people_injured,
# MAGIC     sum(case when P_ISEV ='3' then 1 else 0  end) as people_killed
# MAGIC from workspace.capstone_silver.silver_collisions
# MAGIC     where is_dummy_person = false 
# MAGIC     and P_SEX is not null 
# MAGIC     and age_group_start is not null 
# MAGIC     group by C_YEAR,
# MAGIC         P_SEX,
# MAGIC         age_group_start    
# MAGIC )
# MAGIC
# MAGIC select pe.C_YEAR,
# MAGIC        pe.P_SEX,
# MAGIC        pe.age_group_start,
# MAGIC        p.population,
# MAGIC        pe.people_involved,
# MAGIC        pe.people_injured,
# MAGIC        pe.people_killed,
# MAGIC        round(pe.people_involved * 100000.0 / p.population, 1) as involved_per_100k,
# MAGIC        round(pe.people_killed * 100000.0 / p.population, 2) as killed_per_100k
# MAGIC from people as pe
# MAGIC join workspace.capstone_silver.silver_population as p
# MAGIC     on pe.C_YEAR = P.C_YEAR
# MAGIC     and pe.P_SEX = p.P_SEX 
# MAGIC     and pe.age_group_start = p.age_group_start
# MAGIC order by pe.C_YEAR,
# MAGIC          pe.P_SEX,
# MAGIC          pe.age_group_start

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save gold_collision_rates_by_age_sex

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold table 2. Business question: which age groups and sexes are most at risk per 100,000 people?
# MAGIC -- Counts people first (excluding dummy records and unknown age or sex), then joins to population,
# MAGIC -- so no rows are duplicated.
# MAGIC create or replace table workspace.capstone_gold.gold_collision_rates_by_age_sex as 
# MAGIC with people as (
# MAGIC     select C_YEAR,
# MAGIC            P_SEX,
# MAGIC            age_group_start,
# MAGIC            count(*) as people_involved,
# MAGIC            sum(case when P_ISEV ='2' then 1 else 0 end) as people_injured,
# MAGIC            sum(case when P_ISEV ='3' then 1 else 0  end) as people_killed
# MAGIC     from workspace.capstone_silver.silver_collisions
# MAGIC         where is_dummy_person = false 
# MAGIC         and P_SEX is not null 
# MAGIC         and age_group_start is not null
# MAGIC         group by C_YEAR,
# MAGIC                  P_SEX,
# MAGIC                  age_group_start    
# MAGIC )
# MAGIC
# MAGIC select pe.C_YEAR,
# MAGIC        pe.P_SEX,
# MAGIC        pe.age_group_start,
# MAGIC        p.population,
# MAGIC        pe.people_involved,
# MAGIC        pe.people_injured,
# MAGIC        pe.people_killed,
# MAGIC        round(pe.people_involved * 100000.0 / p.population, 1) as involved_per_100k,
# MAGIC        round(pe.people_killed * 100000.0 / p.population, 2) as killed_per_100k
# MAGIC from people as pe
# MAGIC join workspace.capstone_silver.silver_population as p
# MAGIC     on pe.C_YEAR = P.C_YEAR
# MAGIC     and pe.P_SEX = p.P_SEX 
# MAGIC     and pe.age_group_start = p.age_group_start
# MAGIC     
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify above table

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows,
# MAGIC        sum(people_involved) as people_in_gold,
# MAGIC        (select count(*)
# MAGIC        from workspace.capstone_silver.silver_collisions 
# MAGIC        where is_dummy_person = false 
# MAGIC        and P_SEX is not null
# MAGIC        and age_group_start is not null) as people_in_silver
# MAGIC from workspace.capstone_gold.gold_collision_rates_by_age_sex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Collisions by weather and road surface

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Preview of gold table 3: collisions by weather condition and road surface.
# MAGIC -- The lookup table is joined twice (once for weather, once for road surface) to get readable descriptions.
# MAGIC -- Unknown codes (null) show as 'Unknown'.
# MAGIC select c.C_YEAR,
# MAGIC        coalesce(lw.description, 'Unknown') as weather_condition,
# MAGIC        coalesce(lr.description, 'Unknown') as road_surface,
# MAGIC        count(distinct c.C_CASE) as total_collisions,
# MAGIC        count(distinct case when c.C_SEV ='1' then c.C_CASE end) as fatal_collisions 
# MAGIC from workspace.capstone_silver.silver_collisions as c
# MAGIC left join workspace.capstone_silver.silver_lookup as lw
# MAGIC     on lw.variable='C_WTHR'
# MAGIC     and lw.code = c.C_WTHR
# MAGIC left join workspace.capstone_silver.silver_lookup as lr 
# MAGIC     on lr.variable='C_RSUR'
# MAGIC     and lr.code=c.C_RSUR 
# MAGIC group by c.C_YEAR,
# MAGIC           lw.description,
# MAGIC           lr.description
# MAGIC order by c.C_YEAR,
# MAGIC           total_collisions desc

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save gold_collisions_by_conditions

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold table 3. Business question: which weather and road-surface conditions go with the most collisions?
# MAGIC -- Joins the lookup table twice for readable labels. Dictionary wording is tidied in the case expressions:
# MAGIC -- "Choice is other than the preceding values" becomes 'Other', and null codes become 'Unknown'.
# MAGIC create or replace table workspace.capstone_gold.gold_collisions_by_conditions as
# MAGIC select c.C_YEAR,
# MAGIC        case
# MAGIC            when lw.description is null then 'Unknown'
# MAGIC            when lw.description like 'Choice is other%' then 'Other'
# MAGIC            else lw.description
# MAGIC        end as weather_condition,
# MAGIC        case
# MAGIC            when lr.description is null then 'Unknown'
# MAGIC            when lr.description like 'Choice is other%' then 'Other'
# MAGIC            when lr.description like 'Icy%' then 'Icy (includes packed snow)'
# MAGIC            else lr.description
# MAGIC        end as road_surface,
# MAGIC        count(distinct c.C_CASE) as total_collisions,
# MAGIC        count(distinct case when c.C_SEV = '1' then c.C_CASE end) as fatal_collisions
# MAGIC from workspace.capstone_silver.silver_collisions as c
# MAGIC left join workspace.capstone_silver.silver_lookup as lw
# MAGIC     on lw.variable = 'C_WTHR'
# MAGIC     and lw.code = c.C_WTHR
# MAGIC left join workspace.capstone_silver.silver_lookup as lr
# MAGIC     on lr.variable = 'C_RSUR'
# MAGIC     and lr.code = c.C_RSUR
# MAGIC group by c.C_YEAR,
# MAGIC          lw.description,
# MAGIC          lr.description

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify above table

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows,
# MAGIC        sum(total_collisions) as collisions_in_gold,
# MAGIC        (select count(distinct concat_ws('-', C_YEAR, C_CASE))
# MAGIC         from workspace.capstone_silver.silver_collisions) as collisions_in_silver
# MAGIC from workspace.capstone_gold.gold_collisions_by_conditions

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save gold_collisions_by_hour_weekday

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold table 4. Business question: on which weekdays and at which hours do collisions peak?
# MAGIC -- Used to plan enforcement and safety campaigns.
# MAGIC -- Collisions with an unknown weekday or hour are excluded because they cannot be placed in the grid.
# MAGIC create or replace table workspace.capstone_gold.gold_collisions_by_hour_weekday as
# MAGIC select c.C_YEAR,
# MAGIC        cast(c.C_WDAY as int) as weekday_number,
# MAGIC        w.description as weekday_name,
# MAGIC        cast(c.C_HOUR as int) as hour_of_day,
# MAGIC        count(distinct c.C_CASE) as total_collisions,
# MAGIC        count(distinct case when c.C_SEV = '1' then c.C_CASE end) as fatal_collisions
# MAGIC from workspace.capstone_silver.silver_collisions as c
# MAGIC join workspace.capstone_silver.silver_lookup as w
# MAGIC     on w.variable = 'C_WDAY'
# MAGIC     and w.code = c.C_WDAY
# MAGIC where c.C_WDAY is not null
# MAGIC   and c.C_HOUR is not null
# MAGIC group by c.C_YEAR,
# MAGIC          c.C_WDAY,
# MAGIC          w.description,
# MAGIC          c.C_HOUR

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify above table

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows,
# MAGIC        sum(total_collisions) as collisions_in_gold,
# MAGIC        (select count(distinct concat_ws('-', C_YEAR, C_CASE))
# MAGIC         from workspace.capstone_silver.silver_collisions
# MAGIC         where C_WDAY is not null
# MAGIC           and C_HOUR is not null) as collisions_in_silver
# MAGIC from workspace.capstone_gold.gold_collisions_by_hour_weekday

# COMMAND ----------

# MAGIC %sql
# MAGIC select weekday_name,
# MAGIC        hour_of_day,
# MAGIC        total_collisions
# MAGIC from workspace.capstone_gold.gold_collisions_by_hour_weekday
# MAGIC where C_YEAR = 2019
# MAGIC order by total_collisions desc
# MAGIC limit 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## list gold tables

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in workspace.capstone_gold