-- :name- active-users-by-joined-at
select _id from users where user$joined_at > :since

-- :name- active-users-by-viewed-at
select distinct user_item$user from user_items where user_item$viewed_at > :since

-- :name- active-users-by-ad-updated
select ad$user from ads where ad$updated_at > :since

-- :name- active-users-by-ad-clicked
select distinct ad$click$user from ad_clicks where ad$click$created_at > :since

-- :name- favorited-urls
select item$url
from items
join user_items on user_item$item = items._id
where user_item$favorited_at is not null

-- :name- direct-urls
select item$url from items where item$doc_type = 'item/direct'

-- :name- unique-ad-clicks
select ad$click$ad, count(distinct ad$click$user)
from ad_clicks
group by ad$click$ad

-- :name- latest-ad-clicks
select ad$click$ad, max(ad$click$created_at)
from ad_clicks
group by ad$click$ad

-- :name- charge-amounts-by-status
select ad$credit$ad, ad$credit$charge_status, sum(ad$credit$amount)
from ad_credits
where ad$credit$charge_status is not null
group by ad$credit$ad, ad$credit$charge_status

-- :name- candidate-statuses
select item$direct$candidate_status, count(_id)
from items
where item$direct$candidate_status is not null
group by item$direct$candidate_status

-- :name- favorites
select user_item$user, user_item$item
from user_items
where user_item$favorited_at is not null

-- :name- approved-candidates
select _id, item$url
from items
where item$direct$candidate_status = 'approved'

-- :name- ad-recent-cost
select ad$click$ad, sum(ad$click$cost)
from ad_clicks
where ad$click$created_at > :since
group by ad$click$ad

-- :name- ads-clicked-at
select ad$click$ad, ad$click$user, max(ad$click$created_at)
from ad_clicks
group by ad$click$ad, ad$click$user

-- :name- all-n-likes
select user_item$item, count(_id)
from user_items
where user_item$favorited_at is not null
group by user_item$item

-- :name- feeds-to-sync
select distinct sub$feed$feed
from subs
join feeds on feeds._id = sub$feed$feed
where sub$user in (:v*:user-ids)
  and (feed$synced_at is null or feed$synced_at < :synced-before)

-- :name- existing-feed-titles
select item$title
from items
where item$feed$feed = :feed-id
  and item$title in (:v*:titles)

-- :name- user-by-email
select * from users where user$email = :email

-- :name- user-by-id
select * from users where _id = :user-id

-- :name- user-id-by-email
select _id from users where user$email = :email

-- :name- user-email-by-id
select user$email from users where _id = :user-id

-- :name- user-feed-count
select count(sub$feed$feed)
from subs
where sub$user = :user-id and sub$feed$feed is not null

-- :name- user-feed-item-count
select count(i._id)
from subs s
join items i on i.item$feed$feed = s.sub$feed$feed
where s.sub$user = :user-id
  and s.sub$feed$feed is not null

-- :name- read-urls
select distinct i.item$author_url
from user_items ui
join items i on i._id = ui.user_item$item
where ui.user_item$user = :user-id
  and coalesce(ui.user_item$viewed_at, ui.user_item$favorited_at, ui.user_item$skipped_at) is not null
  and i.item$author_url is not null

-- :name- email-items
select s._id as sub_id, i._id as item_id
from subs s
join items i on i.item$email$sub = s._id
where s.sub$user = :user-id

-- :name- rss-items
select s._id as sub_id, i._id as item_id
from subs s
join items i on i.item$feed$feed = s.sub$feed$feed
where s.sub$user = :user-id and s.sub$feed$feed is not null

-- :name- user-items
select user_item$item, user_item$viewed_at, user_item$favorited_at, user_item$skipped_at
from user_items
where user_item$user = :user-id

-- :name- recent-email-items
select items._id, item$ingested_at
from subs
join items on subs._id = item$email$sub
where sub$user = :user-id
  and item$ingested_at > :since

-- :name- recent-rss-items
select items._id, item$ingested_at
from subs
join items on item$feed$feed = sub$feed$feed
where sub$user = :user-id
  and sub$feed$feed is not null
  and item$ingested_at > :since

-- :name- recent-bookmarks
select user_item$item, user_item$bookmarked_at
from user_items
where user_item$user = :user-id
  and user_item$bookmarked_at > :since

-- :name- subscription-status
select _id, sub$email$unsubscribed_at
from subs
where sub$user = :user-id

-- :name- latest-emails-received-at
select subs._id, max(item$ingested_at)
from subs
join items on item$email$sub = subs._id
where sub$user = :user-id
group by subs._id

-- :name- max-user
select u._id, u.user$email, count(ui._id) as cnt
from user_items ui
join users u on u._id = ui.user_item$user
group by u._id, u.user$email
order by cnt desc
limit 1

-- :name- mean-user
with per as (
  select u._id as _id, u.user$email as user_email, count(ui._id) as cnt
  from user_items ui
  join users u on u._id = ui.user_item$user
  group by u._id, u.user$email
), stats as (
  select avg(cnt) as avg_cnt from per
)
select u._id, u.user$email, per.cnt
from per
join users u on u._id = per._id, stats
order by (per.cnt - stats.avg_cnt)*(per.cnt - stats.avg_cnt) asc
limit 1

-- :name- users-joined-since
select u._id as _id from users u where u.user$joined_at > :since

-- :name- users-viewed-since
select distinct ui.user_item$user as _id from user_items ui where ui.user_item$viewed_at > :since

-- :name- users-ad-updated-since
select distinct a.ad$user as _id from ads a where a.ad$updated_at > :since

-- :name- biggest-feed
select item$feed$feed as _id, count(*) as cnt
from items
group by item$feed$feed
order by cnt desc
limit 1

-- :name- feed-titles
select item$title from items where item$feed$feed = :feed-id limit 10

-- :name- items-per-user
select count(*) as cnt
from user_items ui
group by ui.user_item$user

-- :name- subs-per-user
select count(*) as cnt
from subs s
group by s.sub$user

-- :name- items-per-feed
select count(*) as cnt
from items i
group by i.item$feed$feed

-- :name- count-rows
select count(*) from :i:table

-- :name- count-user-subs
select count(*) from subs where sub$user = :user-id

-- :name- count-user-feed-items
select count(*)
from items
where item$feed$feed is not null
  and item$feed$feed in (select sub$feed$feed from subs where sub$user = :user-id)

-- :name- count-user-items
select count(*) from user_items where user_item$user = :user-id

-- :name- count-user-ad-clicks
select count(*) from ad_clicks where ad$click$user = :user-id

-- :name- count-user-digests
select count(*) from digests where digest$user = :user-id

-- :name- count-user-skips
select count(*) from skips where skip$user = :user-id

-- :name- count-user-ads
select count(*) from ads where ad$user = :user-id

-- :name- count-user-ad-credits
select count(c._id)
from ad_credits c
join ads a on c.ad$credit$ad = a._id
where a.`ad$user` = :user-id
