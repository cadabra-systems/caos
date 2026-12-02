local ngx = require "ngx"
local cjson = require "cjson"
local pgmoon = require "pgmoon"
local string = require "caos.string"
local url = require "caos.url"

--[[
	@brief Клиент PostgreSQL для OpenResty поверх pgmoon - с тем же интерфейсом, что OracleDatabase
	@note new, connect, disconnect, reconnect, query, insert, call и ответы тех же форм: {error,
	selected_rows, affected_rows, rowset} и {error, body}. Код, написанный против OracleDatabase,
	меняет конструктор и SQL, а не обвязку вокруг ответа. collect нет: коллекций SODA больше нет.
	@note Соединение - cosocket OpenResty из пула воркера: disconnect возвращает его в пул, а не
	закрывает, и следующий connect получает уже открытое и вошедшее соединение без рукопожатия.
	@note Параметры уходят протоколом, а не текстом: query(q, ...) берёт $1, $2 и значения после
	запроса. Разбор, привязка и выполнение отправляются одним пакетом - один обмен по сети.
	@note Повтор - только когда сервер заведомо ничего не исполнил. Неявная транзакция фиксируется по
	Sync, последнему сообщению пакета: оборвалось при отправке - Sync не дошёл, и транзакция откатится
	сама, повтор безопасен. Оборвалось при чтении ответа - исход неизвестен, повтор мог бы исполнить
	изменение второй раз; такой вызов возвращает отказ, и повторять его - дело вызывающего с ключом
	идемпотентности.

	@example postgresql://cube:password@db.example:6432/cube?ssl=true&ssl_verify=true&pool_size=32
	@note Параметры строки: ssl, ssl_verify, connection_timeout, send_timeout, read_timeout (мс),
	request_retry, pool_size, keepalive_timeout (мс), application_name, release, channel_binding.
	@note channel_binding (как у libpq): prefer по умолчанию - SCRAM-SHA-256-PLUS, если сервер его
	предлагает и на этой сборке nginx работает resty.openssl.ssl; иначе - SCRAM-SHA-256 без привязки к
	каналу. disable - всегда без неё. pgmoon выбирает PLUS всякий раз, когда сервер его предлагает, а
	для привязки ему нужен сертификат сервера из cosocket через resty.openssl.ssl, который знает только
	перечисленные версии nginx и на прочих падает при загрузке (так на OpenResty 1.31.8). Сервер при
	этом по-прежнему удостоверяется сертификатом TLS (ssl_verify).
	@note release (по умолчанию true): после каждого законченного обмена соединение возвращается в пул,
	и следующий запрос берёт его оттуда же, без входа. Край не зовёт disconnect, а cosocket, не
	возвращённый в пул, закрывается с концом запроса - и каждый запрос платил бы за вход заново.
	Цена - транзакция не переживает вызова; краю она и не нужна: всё атомарное - внутри одного хендлера.
--]]
local PostgreSQL = {}

local function flag(value, default)
	if value == nil then
		return default
	end
	value = tostring(value):lower()
	return value == "true" or value == "1" or value == "yes"
end

function PostgreSQL:new(connection_string)
	local dsn = url.parse(connection_string or "")
	local instance =
	{
		client = nil,
		session = nil,
		hostname = dsn.host or "localhost",
		hostport = tonumber(dsn.port) or 5432,
		dbname = (dsn.path or "/postgres"):sub(2),
		username = dsn.user or "postgres",
		password = dsn.password or "",
		ssl = flag(dsn.query.ssl, false),
		ssl_verify = flag(dsn.query.ssl_verify, true),
		connection_timeout = tonumber(dsn.query.connection_timeout) or 60000,
		send_timeout = tonumber(dsn.query.send_timeout) or 60000,
		read_timeout = tonumber(dsn.query.read_timeout) or 60000,
		request_retry = tonumber(dsn.query.request_retry) or 3,
		pool_size = tonumber(dsn.query.pool_size) or 16,
		keepalive_timeout = tonumber(dsn.query.keepalive_timeout) or 60000,
		application_name = dsn.query.application_name or "caos",
		release = flag(dsn.query.release, true),
		channel_binding = tostring(dsn.query.channel_binding or "prefer"):lower()
	}
	setmetatable(instance, self)
	self.__index = self
	return instance
end

--[[
	@brief Работает ли на этой сборке nginx получение сертификата сервера из cosocket (resty.openssl.ssl)
	@note Проверяется загрузкой модуля один раз на воркер: на неподдерживаемой версии nginx он падает
	при загрузке, и привязку к каналу pgmoon тогда сделать не сможет.
--]]
local channel_binding_available = nil
function PostgreSQL.ChannelBinding()
	if channel_binding_available == nil then
		channel_binding_available = pcall(require, "resty.openssl.ssl")
		if not channel_binding_available then
			ngx.log(ngx.WARN, "PostgreSQL SCRAM channel binding is not available on this nginx: SCRAM-SHA-256 without it")
		end
	end
	return channel_binding_available
end

function PostgreSQL:connect()
	if not self.hostname or string.isEmpty(self.hostname) or not self.hostport or self.hostport < 0 then
		return false
	end
	self:disconnect()

	self.client = pgmoon.new
	(
		{
			host = self.hostname,
			port = self.hostport,
			database = self.dbname,
			user = self.username,
			password = self.password,
			ssl = self.ssl,
			ssl_verify = self.ssl_verify,
			ssl_required = self.ssl,
			application_name = self.application_name,
			pool_size = self.pool_size,
			--[[
				@note Пул по умолчанию у pgmoon - хост, порт, база и пользователь, без пароля, а соединение
				из пула вход уже прошло: клиент с неверным паролем получил бы чужое вошедшее соединение.
				Отпечаток пароля в имени пула разводит их.
			--]]
			pool_name = self.hostname..":"..tostring(self.hostport)..":"..self.dbname..":"..self.username..":"..ngx.md5(self.password)
		}
	)
	self.client.sock:settimeouts(self.connection_timeout, self.send_timeout, self.read_timeout)

	--[[
		@note pgmoon не проверяет отправку пакета и сразу читает ответ: обрыв при отправке и при чтении
		выглядят одинаково - "receive_message: ... closed". Отправка оборачивается здесь, и её отказ
		запоминается: только он и означает, что сервер ничего не исполнил.
	--]]
	local client = self.client
	for _, method in ipairs({"send_message", "send_messages"}) do
		local original = client[method]
		client[method] = function(instance, ...)
			local sent, error = original(instance, ...)
			if not sent then
				instance.unsent = error or "send failed"
			end
			return sent, error
		end
	end

	--[[
		@note Без привязки к каналу из перечня механизмов SASL, который прислал сервер (AuthenticationSASL,
		код 10), убирается SCRAM-SHA-256-PLUS: pgmoon тогда выбирает SCRAM-SHA-256.
	--]]
	if self.ssl and (self.channel_binding == "disable" or not PostgreSQL.ChannelBinding()) then
		local receive = client.receive_message
		client.receive_message = function(instance)
			local t, msg = receive(instance)
			if t == "R" and msg and #msg >= 4 and instance:decode_int(msg:sub(1, 4)) == 10 then
				msg = msg:gsub("SCRAM%-SHA%-256%-PLUS%z", "")
			end
			return t, msg
		end
	end

	local retcode, error = self.client:connect()
	if not retcode then
		ngx.log(ngx.ERR, "PostgreSQL connect to ", self.hostname..":"..tostring(self.hostport), " error: ", error or "Unknown")
		self.client = nil
		self.session = nil
		return false
	end
	self.session = true
	return true
end

--[[
	@param force: закрыть соединение, а не вернуть в пул - после отказа посреди обмена, когда в
	сокете могли остаться непрочитанные байты
--]]
function PostgreSQL:disconnect(force)
	if not self.client then
		return false
	end
	local retval
	if self.session and not force then
		retval = self.client:keepalive(self.keepalive_timeout, self.pool_size)
	else
		retval = self.client:disconnect()
	end
	self.client = nil
	self.session = nil
	return retval
end

function PostgreSQL:reconnect(force)
	if self.session and not (force or false) then
		return true
	end
	for i = 1, 1 + self.request_retry, 1 do
		if self:connect() then
			return true
		end
	end
	return false
end

--[[
	@brief Запрос с одной попыткой повтора на обрыве до исполнения, см. описание модуля
	@return строки и число затронутых, либо nil и причина; третьим - можно ли повторять
--]]
local function execute(self, q, ...)
	for i = 1, 1 + self.request_retry, 1 do
		if not self:reconnect(false) then
			return nil, "not connected", true
		end
		self.client.unsent = nil
		local result, error = self.client:query(q, ...)
		if result then
			if self.release then
				self:disconnect()
			end
			return result
		end
		local unsent = self.client.unsent
		local transport = unsent or (type(error) == "string" and error:find("receive_message", 1, true))
		if not transport then
			-- @note Ответ сервера с ошибкой: обмен закончен до ReadyForQuery, соединение исправно
			if self.release then
				self:disconnect()
			end
			return nil, error, false
		end
		self:disconnect(true)
		if not unsent then
			-- @note Пакет ушёл целиком, ответ потерян: исход неизвестен, повтор - дело вызывающего
			ngx.log(ngx.ERR, "PostgreSQL answer is lost: ", error)
			return nil, error, false
		elseif i > self.request_retry then
			ngx.log(ngx.ERR, "PostgreSQL request is not sent: ", unsent)
			return nil, unsent, true
		end
		ngx.log(ngx.WARN, "PostgreSQL request is not sent (attempt ", i, "): ", unsent)
	end
	return nil, "retry exhausted", true
end

function PostgreSQL:query(q, ...)
	q = string.trim(q or "")
	if string.isEmpty(q) then
		return {error = 5, selected_rows = 0, read_rows = 0, affected_rows = 0, rowset = nil}
	end

	local result, error = execute(self, q, ...)
	if not result then
		ngx.log(ngx.ERR, "PostgreSQL query error: ", error, "; query: ", (q:gsub("[\n\r\t]+", " ")))
		return {error = -1, selected_rows = 0, read_rows = 0, affected_rows = 0, rowset = nil}
	end

	--[[
		@note На оператор без строк pgmoon отдаёт true вместо списка, а на несколько операторов - список
		ответов; здесь, как у OracleDatabase, ответ один - последнего оператора.
	--]]
	local rowset = type(result) == "table" and result or nil
	return
	{
		id = "0",
		error = 0,
		selected_rows = rowset and #rowset or 0,
		read_rows = rowset and #rowset or 0,
		affected_rows = rowset and rowset.affected_rows or 0,
		rowset = rowset
	}
end

function PostgreSQL:insert(table_name, fields)
	if string.isEmpty(table_name) or not fields or not table_name:match("^[%a_][%w_%.]*$") then
		return {error = 5, selected_rows = 0, read_rows = 0, affected_rows = 0, rowset = nil}
	end

	local name_list, placeholder_list, value_list = {}, {}, {}
	for name, value in pairs(fields) do
		if value ~= nil then
			table.insert(name_list, self.client and self.client:escape_identifier(name) or ('"'..tostring(name):gsub('"', '""')..'"'))
			table.insert(value_list, value)
			table.insert(placeholder_list, "$"..#value_list)
		end
	end
	if #name_list < 1 then
		return {error = 5, selected_rows = 0, read_rows = 0, affected_rows = 0, rowset = nil}
	end
	return self:query("INSERT INTO "..table_name.."("..table.concat(name_list, ", ")..") VALUES("..table.concat(placeholder_list, ", ")..")", unpack(value_list))
end

--[[
	@brief Хендлер: api/имя - функция api.имя(params jsonb) с ответом (status, result)
	@note Ответ той же формы, что у OracleDatabase поверх ORDS: {error, body}, error - 0 при 200 и код
	хендлера иначе, body - разобранный result. Нет соединения - error 1; обмен оборвался - nil, как у
	OracleDatabase при исчерпанных повторах.
--]]
function PostgreSQL:call(name, body)
	local schema, handler = tostring(name or ""):match("^([%a_][%w_]*)/([%a_][%w_]*)$")
	if not schema then
		ngx.log(ngx.ERR, "PostgreSQL call name is malformed: ", tostring(name))
		return {error = 1, body = {}}
	end

	local result, error = execute(self, "SELECT status, result::text AS result FROM "..schema.."."..handler.."($1::jsonb)", cjson.encode(body or {}))
	if not result and error == "not connected" then
		return {error = 1, body = {}}
	elseif not result then
		if type(error) == "string" and not error:find("receive_message", 1, true) and error ~= "not connected" then
			-- @note Ответ сервера с ошибкой - сбой самой функции, а не обмена
			ngx.log(ngx.ERR, "PostgreSQL call ", name, " error: ", error)
			return {error = 500, body = {}}
		end
		ngx.log(ngx.ERR, "PostgreSQL call ", name, " is not answered: ", tostring(error))
		return nil
	end

	local row = type(result) == "table" and result[1] or nil
	if not row then
		return {error = -1, body = {}}
	end
	local status = tonumber(row.status) or 500
	local parsed, decoded = pcall(cjson.decode, row.result or "{}")
	return {error = status == 200 and 0 or status, body = parsed and decoded or {}}
end

return PostgreSQL
