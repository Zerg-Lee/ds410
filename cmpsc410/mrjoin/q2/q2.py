from mrjob.job import MRJob
from mrjob.step import MRStep
class customerorders(MRJob): 
    """ The goal of this mapreduce job is to use the data files in /dataset/orders to compute, for every order stockCode, the total country of bought it. So, when the job is finished, each line of the output should contain stockCode for key and country total numbers as the value  """
    def steps(self):
        return [MRStep(mapper=self.id_mapper,reducer=self.id_reducer),MRStep(reducer=self.sum_reducer)]
    
    def id_mapper(self,key,line):
        parts = line.split("\t")

        if len(parts) ==2:#country sheets
            (customerID,country) = (parts[0],parts[1])
            if customerID != "CustomerID":
                yield(customerID,country)

        elif len(parts) ==3:#items sheets
            (stockCode,description,unitPrice) = (parts[0],parts[1],parts[2])
            if stockCode !="StockCode":
                self.set_status("alive") #the heartbeat
        
        elif len(parts) ==5:#order sheets
            (invoiceNo,stockCode,quantity,invoiceDate,customerID) = (parts[0],parts[1],parts[2],parts[3],parts[4])
            if invoiceNo !="InvoiceNo":
                """check is or not data"""
                yield(customerID,stockCode)

    def id_reducer(self,key,value_list):
        the_value_list =list(value_list)
        for value in the_value_list:
            if str(value)[0].isalpha():
                country = value
                break
        the_value_list.remove(country)
        for stockCode in the_value_list:
            yield(stockCode,country)

    def sum_reducer(self,key,value_list):
        number_of_country_code = 0
        not_duplicates_list = []
        for country in value_list:
            if country not in not_duplicates_list:
                not_duplicates_list.append(country)
        for not_duplicates_country_code in not_duplicates_list:
            number_of_country_code = number_of_country_code + 1
        yield (key,number_of_country_code)

if __name__ == '__main__':
    customerorders.run()
