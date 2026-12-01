library(tidyverse)
library(readr)

data_raw_review<- read_csv(file.choose())
data_raw_review

data_raw_rating<- read_csv(file.choose())
data_raw_rating

cleaned_boardgame_26M_review_data<- data_raw_review  %>% 
  mutate(
    rating = as.integer(rating),
    ID = as.integer(ID)
  ) %>% filter(rating > 0 & ID > 0,
               !is.na(user),
               !is.na(rating),
               !is.na(ID)
               ) %>% distinct() %>% group_by(user) %>%
  summarise(
    Avg_Rating_26M_Review = mean(rating,na.rm=TRUE),
    Unique_games_26M_Review = n_distinct(ID),
    Total_Review_26M_Review = n(),
    .groups = 'drop'
  )
cleaned_boardgame_26M_review_data

cleaned_boardgame_18M_rating_data<- data_raw_rating %>% 
  mutate(
    BGGId = as.integer(BGGId),
    Rating = as.numeric(Rating)
  ) %>% filter(BGGId > 0 & Rating > 0 ,
               !is.na(BGGId),
               !is.na(Rating),
               !is.na(Username)
               ) %>% distinct() %>%
  group_by(Username) %>%
  summarise(
    Avg_Rating_18M = mean(Rating),
    Total_Rating_18M = n(),
    .groups = 'drop'
  )
cleaned_boardgame_18M_rating_data

join_report<- cleaned_boardgame_26M_review_data %>%
  inner_join(cleaned_boardgame_18M_rating_data,by=c("user" = "Username"))
join_report

write.csv(join_report,
          'boardgame_45M_final_data_pipeline.csv',
          row.names = FALSE)
getwd()
