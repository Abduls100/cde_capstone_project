create schema if not exists raw;
drop table if exists raw.users cascade;
create table raw.users (
  user_id varchar(64),
  full_name varchar(256),
  email varchar(256),
  phone_number varchar(64),
  city varchar(256),
  signup_at timestamp,
  account_status varchar(256),
  updated_at timestamp,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.restaurants cascade;
create table raw.restaurants (
  restaurant_id varchar(64),
  restaurant_name varchar(1024),
  cuisine_type varchar(256),
  city varchar(256),
  street_address varchar(1024),
  latitude double precision,
  longitude double precision,
  avg_prep_time_mins numeric(12,2),
  is_active boolean,
  created_at timestamp,
  updated_at timestamp,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.couriers cascade;
create table raw.couriers (
  courier_id varchar(64),
  full_name varchar(256),
  phone_number varchar(64),
  city varchar(256),
  vehicle_type varchar(256),
  created_at timestamp,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.orders cascade;
create table raw.orders (
  order_id varchar(64),
  user_id varchar(64),
  restaurant_id varchar(64),
  courier_id varchar(64),
  promo_code varchar(256),
  order_status varchar(256),
  subtotal_amount numeric(12,2),
  delivery_fee numeric(12,2),
  discount_amount numeric(12,2),
  total_amount numeric(12,2),
  placed_at timestamp,
  preparing_at timestamp,
  picked_up_at timestamp,
  delivered_at timestamp,
  cancelled_at timestamp,
  updated_at timestamp,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.order_items cascade;
create table raw.order_items (
  order_item_id varchar(64),
  order_id varchar(64),
  item_name varchar(1024),
  item_category varchar(256),
  quantity integer,
  unit_price numeric(12,2),
  line_total numeric(12,2),
  created_at timestamp,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.payments cascade;
create table raw.payments (
  payment_id varchar(64),
  order_id varchar(64),
  payment_method varchar(256),
  payment_status varchar(256),
  amount numeric(12,2),
  currency varchar(256),
  provider_txn_ref varchar(1024),
  attempt_number integer,
  created_at timestamp,
  updated_at timestamp,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.app_events cascade;
create table raw.app_events (
  event_id varchar(64),
  session_id varchar(64),
  user_id varchar(64),
  order_id varchar(64),
  restaurant_id varchar(64),
  event_name varchar(256),
  event_timestamp timestamp,
  ingested_at timestamp,
  promo_code varchar(256),
  device_platform varchar(256),
  app_version varchar(1024),
  city varchar(256),
  event_properties varchar(65535),
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.driver_gps_pings cascade;
create table raw.driver_gps_pings (
  ping_id varchar(64),
  courier_id varchar(64),
  order_id varchar(64),
  ping_timestamp timestamp,
  received_at timestamp,
  latitude double precision,
  longitude double precision,
  speed_kmh double precision,
  heading_deg double precision,
  accuracy_m double precision,
  courier_status varchar(256),
  battery_pct double precision,
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.marketing_campaigns_promos cascade;
create table raw.marketing_campaigns_promos (
  campaign_promo_id varchar(64),
  campaign_name varchar(1024),
  promo_code varchar(256),
  discount_type varchar(256),
  discount_value varchar(256),
  min_order_subtotal varchar(256),
  start_date varchar(256),
  end_date varchar(256),
  target_city varchar(1024),
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.support_refunds_disputes cascade;
create table raw.support_refunds_disputes (
  ticket_id varchar(64),
  order_id varchar(64),
  reason varchar(256),
  refund_amount varchar(256),
  status varchar(256),
  created_at varchar(256),
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.courier_shifts_incentives cascade;
create table raw.courier_shifts_incentives (
  shift_id varchar(64),
  courier_id varchar(64),
  city varchar(256),
  vehicle_type varchar(256),
  shift_start_ts varchar(256),
  shift_end_ts varchar(256),
  base_hourly_rate varchar(256),
  peak_bonus_per_order varchar(256),
  _loaded_at timestamp default current_timestamp
);
drop table if exists raw.restaurant_commission_contracts cascade;
create table raw.restaurant_commission_contracts (
  contract_id varchar(64),
  restaurant_id varchar(64),
  restaurant_name varchar(1024),
  commission_pct varchar(256),
  onboarding_fee varchar(256),
  effective_from varchar(256),
  effective_to varchar(256),
  _loaded_at timestamp default current_timestamp
);
