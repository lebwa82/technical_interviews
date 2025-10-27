# На вход сервису поступают обновления документов
#
# // в формате protobuf
# message TDocument {
#     string Url = 1;  // URL документа, его уникальный идентификатор
#     uint64 PubDate = 2;  // время заявляемой публикации документа
#     uint64 FetchTime = 3; // время получения данного обновления документа, может рассматриваться как идентификатор версии. Пара (Url, FetchTime) уникальна.
#     string Text = 4; // текст документа
#     uint64 FirstFetchTime = 5; // изначально отсутствует, необходимо заполнить
# }
#
# Документы могут поступать в произвольном порядке (не в том, как они обновлялись),
# также возможно дублирование отдельных сообщений.
#
# Необходимо на выходе формировать такие же сообщения, но с исправленными отдельными полями
# по следующим правилам (всё нижеуказанное - для группы документов с совпадающим полем Url):
#
# - Поле `Text` и `FetchTime` должны быть такими, какими были в документе с наибольшим `FetchTime` на данный момент
# - Поле `PubDate` должно быть таким, каким было у сообщения с наименьшим `FetchTime`
# - Поле `FirstFetchTime` должно быть равно минимальному значению `FetchTime`
#
# То есть в каждый момент времени мы берём `PubDate` и `FirstFetchTime` от самой первой из полученных
# на данный момент версий (если отсортировать их по `FetchTime`), а `Text` - от самой последней.
#
# Данный код будет работать в сервисе, читающим входные сообщения из очереди сообщений (Kafka или подобное),
# и записывающем результат также в очередь. Если `Process` возвращает `None` - то в очередь ничего не пишется.
#
# Интерфейс в коде можно реализовать таким:
from __future__ import annotations

from dataclasses import dataclass
from redis.asyncio import Redis

class CantGetLock(Exception):
    pass

class RedisProblem(Exception):
    pass

@dataclass
class TDocument:
    url: str
    pub_date: int  # current min(FechTime)
    fetch_time: int  # current max
    text: str  # last
    first_fetch_time: int = 0  # current min

    
class TProcessor:
    def get_document_from_kafka():
        pass

    def unlock(doc):
        url = doc.url
        redis.unlock(url)

    def get_lock(doc: TDocument):
        url = doc.url
        redis.create_if_not_exist()
        redis.get_lock(url)

    def serialise(doc):
        return {
            "url": url,
            "pub_date": pub_date,
            "fetch_time": fetch_time,
            "text": text,
            "first_fetch_time": first_fetch_time
        }
    
    def deserialise(json_data):
        return TDocument(
            url = json_data["url"],
            pub_date = json_data["pub_date"],
            fetch_time = json_data["fetch_time"],
            text = json_data["text"],
            first_fetch_time = json_data["first_fetch_time"]
        )


    def process(doc: TDocument):
        try:
            self.get_lock(doc)
        except:
            raise CantGetLock
        
        current_doc = None
        try:
            current_doc = redis.get_doc(doc.url) #то что мы прочитали и исправленную версию отправим назад
            current_doc = self.deserialise(current_doc)
        except NoDoc: #redis exception: no document
            doc.first_fetch_time = doc.fetch_time
            redis.put_doc(serialise(doc), doc.url)
            self.unlock()
            return doc

        if doc == current_doc:
            self.unlock(doc)
            return None
        
        if doc.fetch_time > current_doc.fetch_time:
            current_doc.fetch_time = doc.fetch_time
            current_doc.text = doc.text
        else:
            current_doc.pub_date = doc.pub_date
            current_doc.first_fetch_time = doc.fetch_time

        self.unlock(current_doc)
        redis.put_doc(serialise(current_doc), current_doc.url)
        return current_doc
        

doc = TDocument(url="123", 1, 2, "alsdkj", 0)
doc = TDocument(url="456", 3, 4, "alsdkjdsf", 0)


doc = TDocument(url="aaa", pub_date=123, fetch_time=32423, "alsdkjdsf", 0)
doc = TDocument(url="aaa", 45654354, 67456654, "alsdkjdsf", 0)
doc = TDocument(url="aaa", 654654, 23, "alsdkjdsf", 0)

doc = TDocument(url="aaa", pub_date=123, fetch_time=67456654, "alsdkjdsf", 32423)
doc = TDocument(url="aaa", pub_date=123, fetch_time=654654, "alsdkjdsf", 32423)








на уровне кафки могут быть дубли
я прочитал сообщение: