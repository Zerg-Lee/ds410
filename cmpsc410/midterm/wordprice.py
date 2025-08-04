from mrjob.job import MRJob
class wordprice(MRJob): 
    """ The goal of this mapreduce job is to use the data files in /dataset/orders to compute, for every words will share how much price and how many turn appear in the list, the output should be "word"  [totalprice, appeartime] """
    def mapper(self,key,line):
        parts = line.split("\t")

        if len(parts) ==2:#country sheets
            (customerID,country) = (parts[0],parts[1])
            if customerID != "CustomerID":
                self.set_status("alive") #the heartbeat

        elif len(parts) ==3:#items sheets
            (stockCode,description,unitPrice) = (parts[0],parts[1],parts[2])
            if stockCode !="StockCode":
                if description != "":
                    the_words = description.split()
                    the_avg_price = float(unitPrice)/float(len(the_words))
                    for word in the_words:
                        yield word,[the_avg_price,1]#thr output should be key is the word and with a list that with price of word and count 1 time.

        else:#order sheets
            (invoiceNo,stockCode,quantity,invoiceDate,customerID) = (parts[0],parts[1],parts[2],parts[3],parts[4])
            if invoiceNo !="InvoiceNo":
                """check is or not data"""
                self.set_status("alive");#the heartneat
    def combiner(self,key,value_list):#should get the word,a list of[price,times]
        sumnum =0
        the_times_appear =0
        for value in value_list:
            sumnum = sumnum + float(value[0])
            the_times_appear = the_times_appear +int(value[1])
        yield key,[sumnum,the_times_appear]#do not check the over 200 or not because that will miss the part of data.

    def reducer(self,key,value_list):#get data form mapper or combiner that same form
        sumnum =0
        the_times_appear =0
        for value in value_list:
            sumnum = sumnum + float(value[0])
            the_times_appear = the_times_appear +int(value[1])
        if the_times_appear < 200:# not over 200
            roundnum = round(sumnum,4);#round the decimal to 4
            yield key, [roundnum,the_times_appear]


if __name__ == '__main__':
    wordprice.run()
