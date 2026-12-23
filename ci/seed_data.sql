insert into raw.users (user_id,full_name,email,phone_number,city,signup_at,account_status,updated_at) values
('U1','alice smith','ALICE@EXAMPLE.COM','+351 912-345-678','lisbon','2026-09-01 10:00','Active','2026-09-01 10:00'),
('U1',' Alice Smith ',' alice@example.com ','+351 912-345-678','LISBON','2026-09-01 10:00','active','2026-09-05 10:00'),
('U2','Bob Jones','bob-at-example','(555) 123.4567','Porto','2026-09-02 09:00','active',null);
insert into raw.restaurants (restaurant_id,restaurant_name,cuisine_type,city,street_address,latitude,longitude,avg_prep_time_mins,is_active,created_at,updated_at) values
('R1','Trattoria','Italian','Lisbon','Rua 1',38.7,-9.1,15,true,'2026-08-01','2026-08-01'),
('R2','Sushi Go','Japanese','Porto','Rua 2',41.1,-8.6,20,true,'2026-08-01','2026-08-01');
insert into raw.couriers (courier_id,full_name,phone_number,city,vehicle_type,created_at) values
('C1','carl one','111','Lisbon','Motorcycle','2026-08-01'),('C2','dana two','222','Porto','bicycle','2026-08-01');
insert into raw.orders (order_id,user_id,restaurant_id,courier_id,promo_code,order_status,subtotal_amount,delivery_fee,discount_amount,total_amount,placed_at,preparing_at,picked_up_at,delivered_at,cancelled_at,updated_at) values
('o1','U1','R1','C1','welcome15','Delivered',20,3,3,20,'2026-10-01 12:00','2026-10-01 12:05','2026-10-01 12:30','2026-10-01 13:00',null,'2026-10-01 13:00'),
('o2','U2','R1',null,null,'cancelled',15,2,0,17,'2026-10-02 19:00',null,null,null,'2026-10-02 19:05','2026-10-02 19:05'),
('o3','U2','R2','C2',null,'delivered',30,2,0,32,'2026-10-03 20:00','2026-10-03 20:03','2026-10-03 20:15','2026-10-03 20:30',null,'2026-10-03 20:30'),
('o4','U1','R1','C1',null,'delivered',10,2,0,12,'2026-10-04 10:00','2026-10-04 10:02',null,'2026-10-04 09:50',null,'2026-10-04 10:10');
insert into raw.order_items (order_item_id,order_id,item_name,item_category,quantity,unit_price,line_total,created_at) values
('i1','o1','Pizza','main',1,12,12,'2026-10-01'),('i2','o1','Tiramisu','dessert',2,4,8,'2026-10-01'),
('i3','o3','Sushi set','main',2,14,28,'2026-10-03'),('i4','o4','Soup','starter',1,10,10,'2026-10-04');
insert into raw.payments (payment_id,order_id,payment_method,payment_status,amount,currency,provider_txn_ref,attempt_number,created_at,updated_at) values
('p1','o1','card','FAILED',20,'eur','t1',1,'2026-10-01 12:00','2026-10-01 12:00'),
('p2','o1','card','success',20,'eur','t2',2,'2026-10-01 12:01','2026-10-01 12:01'),
('p3','o4','card','success',12,'eur','t3',1,'2026-10-04 10:00','2026-10-04 10:00');
insert into raw.app_events (event_id,session_id,user_id,order_id,restaurant_id,event_name,event_timestamp,ingested_at,promo_code,device_platform,app_version,city,event_properties) values
('e1','s1','U1',null,'R1','Menu_View','2026-10-01 11:55','2026-10-01 11:56',null,'iOS','1.0','lisbon','{"k":1}'),
('e1','s1','U1',null,'R1','menu_view','2026-10-01 11:55','2026-10-01 12:56',null,'ios','1.0','lisbon','{"k":1}'),
('e2','s1','U1','o1','R1','order_placed','2026-10-01 12:00','2026-10-01 12:01','WELCOME15','ios','1.0','lisbon','{}');
insert into raw.driver_gps_pings (ping_id,courier_id,order_id,ping_timestamp,received_at,latitude,longitude,speed_kmh,heading_deg,accuracy_m,courier_status,battery_pct) values
('g1','C1','o1','2026-10-01 12:35','2026-10-01 12:35',38.7,-9.1,20,90,5,'Delivering',80),
('g2','C1','o1','2026-10-01 12:40','2026-10-01 12:40',38.71,-9.11,25,90,5,'delivering',79);
insert into raw.marketing_campaigns_promos (campaign_promo_id,campaign_name,promo_code,discount_type,discount_value,min_order_subtotal,start_date,end_date,target_city) values
('CMP-001','Welcome','welcome15','Percentage','15','12','2026-09-26','2026-11-16','ALL'),
('CMP-002','Bad','BAD','percentage','10','5','2026-09-26','not a date','ALL');
insert into raw.support_refunds_disputes (ticket_id,order_id,reason,refund_amount,status,created_at) values
('TKT-1','o1','late_delivery','10.50','Approved','2026-10-01 19:02'),('TKT-2','o3','cold_food','5','pending','2026-10-03 21:00');
insert into raw.courier_shifts_incentives (shift_id,courier_id,city,vehicle_type,shift_start_ts,shift_end_ts,base_hourly_rate,peak_bonus_per_order) values
('SHF-1','C1','Lisbon','motorcycle','2026-10-01 11:00:00','2026-10-01 15:00:00','12','2');
insert into raw.restaurant_commission_contracts (contract_id,restaurant_id,restaurant_name,commission_pct,onboarding_fee,effective_from,effective_to) values
('CTR-1','R1','Trattoria','25','150','2026-09-01','2026-10-16');
